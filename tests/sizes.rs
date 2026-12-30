mod common;

use base64::{Engine, engine::general_purpose::STANDARD};
use common::cli;
use kafka_data_generator::{
    Limit, Result,
    scenario::{Event, Scenario},
};
use serde_json::{Value, json};
use std::num::NonZeroUsize;

fn spec() -> Value {
    serde_json::from_str(include_str!("../scenarios/sizes.json")).unwrap()
}

#[test]
fn weighted_sizes_are_repeatable_and_independent_of_keys() -> Result<()> {
    let mut config = spec();
    config["encoding"]["size"] = json!([
        {"bytes":5,"weight":90},{"bytes":50,"weight":9},{"bytes":1000,"weight":1}
    ]);
    let scenario = Scenario::parse(&config.to_string())?;
    let limit = Limit::Count(NonZeroUsize::new(20000).unwrap());
    let trace = |cfg: &Value| -> Result<Vec<_>> {
        Scenario::parse(&cfg.to_string())?
            .records(limit, 0)
            .collect()
    };
    let expected = trace(&config)?;
    let mut counts = [0usize; 3];
    for (a, b) in expected.iter().zip(scenario.records(limit, 0)) {
        let b = b?;
        assert_eq!(a.value, b.value);
        let bytes = STANDARD.decode(a.value.as_str().unwrap())?;
        counts[match bytes.len() {
            5 => 0,
            50 => 1,
            1000 => 2,
            n => panic!("unexpected size {n}"),
        }] += 1;
    }
    for (n, target) in counts.into_iter().zip([18000, 1800, 200]) {
        assert!(n.abs_diff(target) < 200, "{counts:?}");
    }
    config["encoding"] = json!({"type":"text","size":16});
    for (binary, text) in expected.iter().zip(trace(&config)?) {
        assert_eq!(binary.key, text.key);
        let s = text.value.as_str().unwrap();
        assert!(s.is_ascii() && s.len() == 16);
    }
    let first = |cfg: &Value| -> Result<Value> {
        Ok(Scenario::parse(&cfg.to_string())?
            .records(Limit::Default, 0)
            .next()
            .unwrap()?
            .value)
    };
    let text = first(&config)?;
    config["source"]["seed"] = json!(43);
    assert_ne!(text, first(&config)?);
    Ok(())
}

#[test]
fn utf8_is_counted_in_bytes_without_json_quotes_or_escape_sequences() -> Result<()> {
    let mut cfg = spec();
    cfg["encoding"] = json!({"type":"text"});
    cfg["value"] = json!("☕\n{{source.device}}");
    let input = cfg.to_string();
    let plan = cli(&["plan", "-", "--sample", "3"], input.as_bytes());
    let plan: Value = serde_json::from_slice(&plan.stdout)?;
    let records = cli(&["generate", "3", "-"], input.as_bytes());
    let values = serde_json::Deserializer::from_slice(&records.stdout)
        .into_iter::<String>()
        .collect::<serde_json::Result<Vec<_>>>()?;
    assert_eq!(values.len(), 3);
    assert!(values.iter().all(|v| v.starts_with("☕\ndevice-")));
    assert!(plan.get("topics").is_none());
    assert_eq!(plan["records"], 1000);
    assert_eq!(plan["value_bytes"]["count"], 3);
    assert_eq!(
        plan["value_bytes"]["total"],
        values.iter().map(String::len).sum::<usize>()
    );
    Ok(())
}

#[test]
fn raw_trace_requires_the_right_encoding_and_byte_count() -> Result<()> {
    for (kind, good, bad) in [("binary", "AP8=", "AA=="), ("text", "é", "☕")] {
        let mut cfg = spec();
        cfg["encoding"] = json!({"type":kind,"size":2});
        let scenario = Scenario::parse(&cfg.to_string())?;
        let read = |key: &str, v: Value| {
            Event::read(
                &json!({
                    "topic":"payloads.benchmark", "at_ms":0, "key":key, "value":v
                })
                .to_string(),
                &scenario,
                0,
            )
        };
        assert_eq!(read("k", json!(good))?.value, good);
        assert!(read("", json!(good)).is_err());
        for v in [Value::Null, json!(2), json!(bad), json!("!!!")] {
            assert!(read("k", v).is_err());
        }
    }
    Ok(())
}

#[test]
fn lifecycle_duplicates_and_tombstones_contribute_to_the_sample_by_topic() -> Result<()> {
    let mut cfg: Value = serde_json::from_str(include_str!("../scenarios/lifecycle.json"))?;
    cfg["outputs"][0]["encoding"] = json!({"type":"text","size":10});
    cfg["outputs"][0]["compact"] = json!(true);
    cfg["outputs"][0]["tombstone_when"] = json!({"state":"SHIPPED"});
    cfg["outputs"][1]["encoding"] = json!({"type":"binary","size":50});
    let scenario = Scenario::parse(&cfg.to_string())?;
    let plan = scenario.plan_with_sizes(NonZeroUsize::new(200).unwrap())?;
    assert_eq!(plan["value_bytes"]["count"], 120);
    assert_eq!(plan["topics"][0]["value_bytes"]["min"], 0);
    assert_eq!(plan["topics"][0]["value_bytes"]["total"], 60 * 10);
    assert_eq!(plan["topics"][1]["value_bytes"]["total"], 40 * 50);
    assert_eq!(plan["value_bytes"]["total"], 2600);
    let payments = scenario
        .records(Limit::Default, 0)
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .filter(|r| r.output == 1)
        .take(2)
        .collect::<Vec<_>>();
    assert_eq!(payments[0].value, payments[1].value);
    Ok(())
}

#[test]
fn template_fields_and_serialized_json_have_separate_size_controls() -> Result<()> {
    let mut cfg = spec();
    cfg["encoding"] = json!({"type":"json"});
    cfg["source"]["vars"]["body"] =
        json!({"type":"bytes","size":[{"bytes":1,"weight":2},{"bytes":20,"weight":1}]});
    cfg["source"]["values"][0]["body"] = json!("{{var.body}}");
    cfg["pad_to_bytes"] = json!([{"bytes":100,"weight":1},{"bytes":250,"weight":2}]);
    let scenario = Scenario::parse(&cfg.to_string())?;
    let mut fields = std::collections::BTreeSet::new();
    let mut sizes = std::collections::BTreeSet::new();
    for row in scenario.records(Limit::Default, 0) {
        let value = row?.value;
        fields.insert(value["body"].as_str().unwrap().len());
        sizes.insert(serde_json::to_vec(&value)?.len());
    }
    assert_eq!(fields, [1, 20].into());
    assert_eq!(sizes, [100, 250].into());
    let valid = cfg.clone();
    cfg["source"]["vars"]["body"]["size"] =
        json!([{"bytes":1,"weight":999},{"bytes":5000,"weight":1}]);
    assert!(Scenario::parse(&cfg.to_string()).is_err());
    let mut cfg = valid;
    cfg["pad_to_bytes"][0] = json!({"bytes":1,"weight":1});
    cfg["pad_to_bytes"][1]["weight"] = json!(100000);
    assert!(Scenario::parse(&cfg.to_string()).is_err());
    Ok(())
}

#[test]
fn invalid_sizes_and_ambiguous_templates_fail_offline() {
    for invalid in [
        json!(0),
        json!(1048577),
        json!([]),
        json!([{"bytes":20,"weight":0}]),
        json!([{"bytes":0,"weight":2}]),
        json!([{"bytes":1,"weight":0.5}]),
        json!([{"bytes":1,"weight":1,"typo":5}]),
    ] {
        let mut cfg = spec();
        cfg["encoding"]["size"] = invalid;
        assert!(Scenario::parse(&cfg.to_string()).is_err(), "{cfg}");
    }
    for encoding in [
        json!({"type":"text"}),
        json!({"type":"binary"}),
        json!({"type":"json","size":1}),
    ] {
        let mut cfg = spec();
        cfg["encoding"] = encoding;
        assert!(Scenario::parse(&cfg.to_string()).is_err(), "{cfg}");
    }
    for kind in ["binary", "text"] {
        let mut cfg = spec();
        cfg["encoding"]["type"] = json!(kind);
        cfg["value"] = json!("abc");
        assert!(Scenario::parse(&cfg.to_string()).is_err());
    }
    for flag in ["0", "-1", "100.5"] {
        let out = cli(&["plan", "sizes", "--sample", flag], b"");
        assert!(!out.status.success() && out.stdout.is_empty());
    }
}
