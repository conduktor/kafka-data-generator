mod common;

use common::cli;
use kafka_data_generator::{
    Limit, Result,
    scenario::{Event, Scenario},
};
use serde_json::{Value, json};
use std::num::NonZeroUsize;

const DISTRIBUTION: &str = include_str!("../scenarios/distribution.json");
const LIFECYCLE: &str = include_str!("../scenarios/lifecycle.json");

#[test]
fn fixed_seed_replays_keys_and_exact_field_bytes() -> Result<()> {
    let mut spec: Value = serde_json::from_str(DISTRIBUTION)?;
    spec["source"]["values"][0]["copy"] = json!(["{{var.customer}}", "customer-{{var.customer}}"]);
    let generate = |config: &Value| {
        let output = cli(&["generate", "40", "-"], config.to_string().as_bytes());
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        output.stdout
    };
    let a = generate(&spec);
    spec["source"]["vars"]["another"] = json!({"type":"uniform", "cardinality":42});
    assert_eq!(generate(&spec), a);
    spec["source"]["seed"] = json!(43);
    assert_ne!(generate(&spec), a);
    let values = serde_json::Deserializer::from_slice(&a)
        .into_iter::<Value>()
        .collect::<serde_json::Result<Vec<_>>>()?;
    assert_eq!(values.len(), 40);
    for row in &values {
        assert!(row["copy"][0].as_u64().unwrap() < 1000);
        assert_eq!(row["copy"][1], row["customer_id"]);
        assert_eq!(row["customer_id"], format!("customer-{}", row["copy"][0]));
        let bytes = row["payload"].as_str().unwrap();
        assert_eq!(bytes.len(), 1024);
        assert_eq!(serde_json::to_vec(bytes)?.len(), 1026); // Just the JSON quotes.
    }
    assert_ne!(values[0]["payload"], values[1]["payload"]);
    Ok(())
}

#[test]
fn key_frequencies_follow_the_finite_zipf_law_and_hot_share() -> Result<()> {
    let mut spec: Value = serde_json::from_str(DISTRIBUTION)?;
    spec["source"]["values"] = json!([{
        "customer_id":"{{var.customer}}", "merchant":"{{var.merchant}}", "region":"{{var.region}}"
    }]);
    spec["stages"][0]["rate"] = json!(10_000);
    let scenario = Scenario::parse(&spec.to_string())?;
    let mut customers = [0; 1000];
    let mut merchants = [0; 100];
    let mut regions = [0; 8];
    for result in scenario.records(Limit::Default, 0) {
        let record = result?;
        customers[record.key.parse::<usize>()?] += 1;
        merchants[record.value["merchant"].as_u64().unwrap() as usize] += 1;
        regions[record.value["region"].as_u64().unwrap() as usize] += 1;
    }
    assert_eq!(scenario.plan()["records"], 100_000);
    assert_eq!(customers.iter().sum::<usize>(), 100_000);
    let total: f64 = (1..=1000).map(|k| libm::pow(f64::from(k), -1.1)).sum();
    for rank in [1, 2, 3, 10, 100] {
        let expected = libm::pow(rank as f64, -1.1) / total;
        let share = customers[rank - 1] as f64 / 100_000.0;
        assert!(
            (share - expected).abs() < 0.005,
            "rank {rank}: {share} vs {expected}"
        );
    }
    assert!(customers.iter().all(|&count| count > 0));
    assert!((79_000..=81_000).contains(&merchants[0]));
    assert!(
        merchants[1..]
            .iter()
            .all(|&count| (130..=280).contains(&count))
    );
    assert!(
        regions
            .iter()
            .all(|&count| (12_000..=13_000).contains(&count))
    );
    Ok(())
}

#[test]
fn degenerate_keys_and_repeated_byte_fields_have_explicit_bounds() -> Result<()> {
    let mut spec: Value = serde_json::from_str(DISTRIBUTION)?;
    spec["source"]["vars"] = json!({
        "single":{"type":"zipf","cardinality":1,"exponent":1},
        "hot":{"type":"hot","cardinality":2,"share":1},
        "cold":{"type":"hot","cardinality":2,"share":0}
    });
    spec["source"]["values"] = json!([{
        "customer_id":"{{var.single}}", "keys":["{{var.hot}}","{{var.cold}}"]
    }]);
    let scenario = Scenario::parse(&spec.to_string())?;
    for result in scenario.records(Limit::Default, 0).take(50) {
        let record = result?;
        assert_eq!(record.key, "0");
        assert_eq!(record.value["keys"], json!([0, 1]));
    }
    spec["source"]["vars"]["p"] = json!({"type":"bytes","size":524_289});
    spec["source"]["values"][0]["twice"] = json!("{{var.p}}-{{var.p}}");
    let error = Scenario::parse(&spec.to_string()).err().unwrap();
    assert!(error.to_string().contains("1 MiB"));
    Ok(())
}

#[test]
fn interleaved_lifecycles_preserve_event_time_duplicates_and_cross_topic_keys() -> Result<()> {
    let scenario = Scenario::parse(LIFECYCLE)?;
    let plan = scenario.plan();
    assert_eq!(plan["entities"], 20);
    assert_eq!(plan["records"], 120);
    assert_eq!(plan["topics"][0]["records"], 80);
    assert_eq!(plan["topics"][1]["records"], 40);
    assert_eq!(plan["duration_ms"], 5700);
    let result = cli(&["preview", "-"], LIFECYCLE.as_bytes());
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let mut trace = Vec::new();
    let mut previous = 0;
    for line in std::str::from_utf8(&result.stdout)?.lines() {
        let record = Event::read(line, &scenario, previous)?;
        previous = record.at.as_millis().try_into()?;
        trace.push(record);
    }
    assert_eq!(trace.len(), 120);
    assert_eq!(previous, scenario.duration().as_millis() as u64);
    assert_eq!(trace[0].key, "order-0");
    assert_eq!(trace[1].key, "order-1");
    for i in 0..20 {
        let group: Vec<_> = trace
            .iter()
            .filter(|event| event.key == format!("order-{i}"))
            .collect();
        let start = 250 * (i + 1);
        assert_eq!(group.len(), 6);
        assert_eq!(group[0].value["state"], "CREATED");
        assert_eq!(group[0].value["event_ms"], start);
        assert_eq!(group[1].value["state"], "SHIPPED");
        assert_eq!(group[1].value["event_ms"], start + 400);
        assert_eq!(group[2].value["state"], "PAID");
        assert_eq!(group[2].value["event_ms"], start + 100);
        for record in &group[2..] {
            assert_eq!(record.at.as_millis(), (start + 700) as u128);
            assert_eq!(record.value, group[2].value);
            assert_eq!(record.value["customer_id"], group[0].value["customer_id"]);
        }
        assert_eq!(
            group.iter().map(|r| r.output).collect::<Vec<_>>(),
            [0, 0, 0, 0, 1, 1]
        );
    }
    Ok(())
}

#[test]
fn filters_advance_event_time_and_only_matched_steps_extend_the_cycle() -> Result<()> {
    let spec = json!({
        "source":{"type":"lifecycle","steps":[
            {"after_ms":5, "value":{"id":"{{entity}}","publish":true, "deleted":false, "sent":"{{elapsed_ms}}"}},
            {"after_ms":10,"value":{"publish":false}},
            {"after_ms":15,"duplicates":1,"value":{"id":"{{entity}}","publish":true, "deleted":true}},
            {"after_ms":20,"delay_ms":10_000,"value":{"publish":false}}
        ]},
        "topic":"sessions","key":"id","encoding":{"type":"json"},
        "compact":true,"when":{"publish":true},"tombstone_when":{"deleted":true},
        "stages":[{"shape":"constant","seconds":1,"rate":1}]
    });
    let scenario = Scenario::parse(&spec.to_string())?;
    let records = scenario
        .records(Limit::Default, 0)
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(records.len(), 3);
    assert_eq!(scenario.plan()["records"], 3);
    assert_eq!(scenario.plan()["duration_ms"], 1030);
    assert_eq!(records[0].value["sent"], 1005);
    for deleted in &records[1..] {
        assert_eq!(deleted.key, records[0].key);
        assert_eq!(deleted.at.as_millis(), 1030);
        assert!(deleted.value.is_null());
    }
    Ok(())
}

#[test]
fn count_can_end_mid_entity_and_repeating_flushes_delayed_copies() -> Result<()> {
    let mut spec: Value = serde_json::from_str(LIFECYCLE)?;
    spec["stages"] = json!([
        {"shape":"linear","seconds":1,"from":1,"to":4,"seed":72},
        {"shape":"pause","seconds":1},
        {"shape":"constant","seconds":1,"rate":3,"seed":11}
    ]);
    let scenario = Scenario::parse(&spec.to_string())?;
    let preview = scenario
        .records(Limit::Default, 1)
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(preview.len(), 30);
    let count = NonZeroUsize::new(31).unwrap();
    let records = scenario
        .records(Limit::Count(count), 1)
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(records.len(), count.get());
    for (event, row) in preview.iter().zip(&records) {
        assert_eq!(event.value, row.value);
        assert_eq!(event.at, row.at);
    }
    assert!(records.last().unwrap().at >= scenario.duration());
    assert_eq!(records.last().unwrap().key, "order-5");
    let repeated = scenario
        .records(Limit::Continuous, 1)
        .take(100)
        .collect::<Result<Vec<_>>>()?;
    assert!(repeated.windows(2).all(|w| w[0].at <= w[1].at));
    Ok(())
}

#[test]
fn extreme_cardinalities_delays_and_duplicate_counts_stay_lazy() -> Result<()> {
    let mut spec: Value = serde_json::from_str(LIFECYCLE)?;
    spec["source"]["vars"]["customer"] = json!({"type":"zipf","cardinality":u32::MAX,"exponent":1});
    spec["source"]["steps"][1]["delay_ms"] = json!(u32::MAX);
    spec["source"]["steps"][1]["duplicates"] = json!(u16::MAX);
    spec["stages"] = json!([{"shape":"constant","seconds":100,"rate":1_000_000}]);
    let scenario = Scenario::parse(&spec.to_string())?;
    assert_eq!(
        scenario.plan()["records"],
        100_000_000u64 * (2 + 2 * 65_536)
    );
    let events = scenario
        .records(Limit::Default, 1)
        .take(3)
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(events.len(), 3);
    assert_eq!(events[2].key, "order-2");
    spec["stages"][0]["seconds"] = json!(4_000_000_000u32);
    assert!(Scenario::parse(&spec.to_string()).is_err());
    Ok(())
}

#[test]
fn invalid_distributions_lifecycle_inputs_and_dynamic_filters_fail_offline() -> Result<()> {
    let mut spec: Value = serde_json::from_str(DISTRIBUTION)?;
    for invalid in [
        json!({"type":"uniform","cardinality":0}),
        json!({"type":"zipf","cardinality":2,"exponent":0}),
        json!({"type":"zipf","cardinality":0,"exponent":1}),
        json!({"type":"hot","cardinality":1,"share":1}),
        json!({"type":"hot","cardinality":100,"share":1.1}),
        json!({"type":"hot","cardinality":100,"share":-0.01}),
        json!({"type":"bytes","size":0}),
        json!({"type":"bytes","size":1_048_577}),
        json!({"type":"uniform","cardinality":2,"share":1}),
    ] {
        spec["source"]["vars"]["customer"] = invalid;
        assert!(Scenario::parse(&spec.to_string()).is_err(), "{spec}");
    }
    for (path, invalid) in [
        ("/source/steps/0/value/order_id", json!("{{var.unknown}}")),
        ("/source/steps/0/value/order_id", json!("{{entity")),
        ("/source/steps/1/after_ms", json!(-1)),
        ("/source/steps/1/duplicates", json!(65536)),
        ("/source/steps/1/delay_ms", json!(-10)),
        ("/outputs/1/when", json!({"customer_id":42})),
        ("/source/steps", json!([])),
    ] {
        let mut spec: Value = serde_json::from_str(LIFECYCLE)?;
        *spec.pointer_mut(path).unwrap() = invalid;
        assert!(Scenario::parse(&spec.to_string()).is_err(), "{spec}");
    }
    Ok(())
}

#[test]
fn exact_json_value_size_includes_escaping_and_variable_width_fields() -> Result<()> {
    let mut spec: Value = serde_json::from_str(DISTRIBUTION)?;
    spec["source"]["values"] = json!([{"customer_id":"{{seq}}","text":"café\n\""}]);
    spec["pad_to_bytes"] = json!(512);
    let scenario = Scenario::parse(&spec.to_string())?;
    assert_eq!(scenario.plan()["pad_to_bytes"], 512);
    for record in scenario.records(Limit::Default, 0).take(105) {
        assert_eq!(serde_json::to_vec(&record?.value)?.len(), 512);
    }
    for invalid in [json!(0), json!(2), json!(1048577)] {
        spec["pad_to_bytes"] = invalid;
        assert!(Scenario::parse(&spec.to_string()).is_err());
    }
    spec["pad_to_bytes"] = json!(512);
    spec["source"]["values"][0]["padding"] = json!("preserve me");
    assert!(Scenario::parse(&spec.to_string()).is_err());
    Ok(())
}
