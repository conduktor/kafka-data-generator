use serde_json::Value;
use std::{
    io::Write,
    process::{Command, Output, Stdio},
};

fn cli(args: &[&str], stdin: &[u8]) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_kafka-data-generator"))
        .args(args)
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(stdin).unwrap();
    child.wait_with_output().unwrap()
}

#[test]
fn generated_jsonl_is_deterministic_and_can_span_cycles() {
    let out = cli(&["generate", "8", "stock"], &[]);
    assert!(out.status.success() && out.stderr.is_empty());
    assert_eq!(out.stdout, cli(&["generate", "8", "stock"], &[]).stdout);
    let rows: Vec<Value> = serde_json::Deserializer::from_slice(&out.stdout)
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(rows.len(), 8);
    assert_eq!(rows[7]["sequence"], 7);
    assert_eq!(rows[7]["sku"], "sku-3");
}

#[test]
fn offline_examples_round_trip_through_stdin() {
    for name in ["payments", "stock", "traffic"] {
        let example = cli(&["example", name], &[]);
        let preview = cli(&["preview", "-"], &example.stdout);
        assert!(preview.status.success() && preview.stderr.is_empty());
        assert_eq!(preview.stdout, cli(&["preview", name], &[]).stdout);
    }
}

#[test]
fn errors_never_mix_with_records() {
    for args in [&["generate", "0"], &["generate", "-1"], &["preview", "-"]] {
        let out = cli(args, &[]);
        assert!(!out.status.success() && out.stdout.is_empty() && !out.stderr.is_empty());
    }
}

#[test]
fn invalid_traces_fail_before_contacting_kafka() {
    let out = cli(
        &["replay", "stock"],
        &cli(&["preview", "payments"], &[]).stdout,
    );
    assert!(!out.status.success() && out.stdout.is_empty());
    assert!(
        String::from_utf8(out.stderr)
            .unwrap()
            .contains("trace line 1: expected topic store.stock")
    );
}
