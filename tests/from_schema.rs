mod common;
#[path = "common/orders.rs"]
mod orders;
use base64::{Engine, engine::general_purpose::STANDARD};
use common::cli;
use serde_json::{Value, json};

#[test]
fn schemas_emit_streaming_scenarios_with_the_same_seeded_values() {
    let avro: Value = serde_json::from_str(include_str!("../scenarios/stock.json")).unwrap();
    let schema = json!({"type":"object","properties":{"id":{"type":"integer"},"ref":{"type":"string","format":"uuid"}},"required":["id","ref"]});
    for (format, key, encoding, bytes) in [
        (
            "avro",
            "sku",
            "avro",
            serde_json::to_vec(&avro["encoding"]["schema"]).unwrap(),
        ),
        (
            "json-schema",
            "id",
            "json",
            serde_json::to_vec(&schema).unwrap(),
        ),
        (
            "protobuf",
            "orderId",
            "protobuf",
            STANDARD.decode(orders::DESCRIPTOR_BASE64).unwrap(),
        ),
    ] {
        let mut args = vec!["from-schema", format, "-", "--seed", "991"];
        if format == "protobuf" {
            args.extend(["--message", "shop.Order"]);
        }
        let samples = cli(&[args.clone(), vec!["--count", "205"]].concat(), &bytes);
        assert!(
            samples.status.success(),
            "{}",
            String::from_utf8_lossy(&samples.stderr)
        );
        args.extend(["--scenario", "shop.created", "--key", key]);
        let spec = cli(&args, &bytes);
        assert!(
            spec.status.success(),
            "{}",
            String::from_utf8_lossy(&spec.stderr)
        );
        let plan = cli(&["plan", "-"], &spec.stdout);
        let plan: Value = serde_json::from_slice(&plan.stdout).unwrap();
        assert_eq!(plan["encoding"], encoding);
        assert_eq!(plan["records"], 100);
        let generated = cli(&["generate", "205", "-"], &spec.stdout);
        assert!(generated.status.success());
        assert_eq!(samples.stdout, generated.stdout);
        let lines: Vec<_> = samples.stdout.split(|b| *b == b'\n').collect();
        assert_ne!(lines[0], lines[100]);
    }
}

#[test]
fn malformed_options_and_unsafe_keys_fail_before_writing_stdout() {
    let schema = br#"{"type":"object","properties":{"id":{"type":"integer"}}}"#;
    for args in [
        &["--message", "shop.Order"][..],
        &["--scenario", "missing-key"],
        &["--key", "id"],
        &["--scenario", "optional", "--key", "id"],
        &["--seed", "1", "--seed", "2"],
        &["--count", "0"],
        &["--count", "1", "--scenario", "ambiguous", "--key", "id"],
    ] {
        let output = cli(
            &[&["from-schema", "json-schema", "-"][..], args].concat(),
            schema,
        );
        assert!(!output.status.success() && output.stdout.is_empty() && !output.stderr.is_empty());
    }
    let output = cli(
        &["from-schema", "protobuf", "-", "--message", "bad.Unknown"],
        &STANDARD.decode(orders::DESCRIPTOR_BASE64).unwrap(),
    );
    assert!(!output.status.success() && output.stdout.is_empty());
}
