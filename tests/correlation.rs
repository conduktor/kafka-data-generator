mod common;
use common::cli;
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn rows(args: &[&str], input: &str) -> Vec<Value> {
    let output = cli(args, input.as_bytes());
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::Deserializer::from_slice(&output.stdout)
        .into_iter::<Value>()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[test]
fn a_payment_retry_never_duplicates_the_order_or_shipment() {
    let trace = rows(&["preview", "checkout"], "");
    let mut groups: BTreeMap<&str, Vec<&Value>> = BTreeMap::new();
    for (i, event) in trace.iter().enumerate() {
        assert_eq!(event["at_ms"], 250 * (i + 1));
        assert_eq!(event["key"], event["value"]["order_id"]);
        groups
            .entry(event["key"].as_str().unwrap())
            .or_default()
            .push(event);
    }
    assert_eq!(groups.len(), 75);
    assert_eq!(groups.values().filter(|g| g.len() == 4).count(), 15);
    for group in groups.values() {
        let (order, rest) = group.split_first().unwrap();
        let (shipment, attempts) = rest.split_last().unwrap();
        assert_eq!(order["topic"], "orders.created");
        assert_eq!(shipment["topic"], "shipments.dispatched");
        assert_eq!(shipment["value"]["payment_attempt"], attempts.len());
        assert!(matches!(attempts.len(), 1 | 2));
        for (i, attempt) in attempts.iter().enumerate() {
            assert_eq!(attempt["topic"], "payments.transactions");
            assert_eq!(attempt["value"]["attempt"], i + 1);
            assert_eq!(
                attempt["value"]["status"],
                if i + 1 == attempts.len() {
                    "APPROVED"
                } else {
                    "DECLINED"
                }
            );
            for field in ["amount_cents", "currency", "email"] {
                assert_eq!(attempt["value"][field], order["value"][field]);
            }
        }
    }
    let values = rows(&["generate", "241", "checkout"], "");
    assert!(trace.iter().zip(&values).all(|(e, v)| &e["value"] == v));
    assert_eq!(values[240]["order_id"], "order-0-75");
}

fn custom() -> Value {
    json!({
        "source": {"type":"templates", "values":[
            {"sensor":"sensor-{{cycle}}", "reading":35, "alarm":true, "observed":"{{elapsed_ms}}"},
            {"sensor":"sensor-{{cycle}}", "reading":10, "alarm":false, "observed":"{{elapsed_ms}}"}
        ]},
        "outputs":[
            {"topic":"telemetry","key":"sensor","encoding":{"type":"json"}},
            {"topic":"alerts","key":"device","encoding":{"type":"json"}, "when":{"alarm":true},
             "value":{"device":"{{source.sensor}}","observed":"{{source.observed}}",
                "payload":[{"temperature":"{{source.reading}}","active":"{{source.alarm}}"}],
                "id":"{{source.sensor}}-{{source.reading}}"}}
        ],
        "stages":[{"shape":"constant","seconds":1,"rate":5,"seed":29}]
    })
}

#[test]
fn custom_sources_keep_types_and_timestamps_even_in_a_partial_cycle() {
    let input = custom().to_string();
    let trace = rows(&["preview", "-"], &input);
    assert_eq!(trace.len(), 5);
    for i in [0, 3] {
        let source = &trace[i];
        let copy = &trace[i + 1];
        assert_eq!(source["key"], copy["key"]);
        assert_eq!(copy["value"]["observed"], source["at_ms"]);
        assert_eq!(copy["value"]["id"], format!("sensor-{}-35", i / 3));
        assert_eq!(
            copy["value"]["payload"],
            json!([{"temperature":35,"active":true}])
        );
    }
    let plan = &rows(&["plan", "-"], &input)[0];
    assert_eq!(plan["records"], 5);
    assert_eq!(plan["topics"][0]["records"], 3);
    assert_eq!(plan["topics"][1]["records"], 2);
}

#[test]
fn invalid_outputs_are_detected_offline() {
    let mut examples = Vec::new();
    for (path, invalid) in [
        ("/outputs/1/topic", json!("telemetry")),
        ("/outputs/1/key", json!("absent")),
        ("/outputs/1/value/device", json!("{{source.absent}}")),
        ("/outputs/1/when", json!({"observed":0})),
        ("/outputs/1/when", json!({"alarm":"true"})),
        ("/outputs/1/when", json!({"missing":1})),
        (
            "/outputs/1/encoding",
            json!({"type":"avro","schema":{"type":"record","name":"Alert","fields":[{"name":"device","type":"int"}]}}),
        ),
        ("/outputs", json!([])),
    ] {
        let mut spec = custom();
        *spec.pointer_mut(path).unwrap() = invalid;
        examples.push(spec);
    }
    let mut ambiguous = custom();
    ambiguous["topic"] = json!("other");
    examples.push(ambiguous);
    for spec in examples {
        let result = cli(&["plan", "-"], spec.to_string().as_bytes());
        assert!(
            !result.status.success() && result.stdout.is_empty(),
            "{spec}"
        );
    }
}

#[test]
fn replay_cannot_redirect_a_record_to_an_undeclared_topic() {
    let trace = rows(&["preview", "checkout"], "");
    let mut first = trace[0].clone();
    first["topic"] = json!("other");
    let output = cli(&["replay", "checkout"], first.to_string().as_bytes());
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("undeclared topic"));
}
