use std::process::Command;
mod common;
use common::cli;
use serde_json::Value;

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
    for name in ["payments", "stock", "traffic", "checkout"] {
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

#[test]
fn rejects_inconsistent_security_settings_without_echoing_credentials() {
    let secret = "value-that-must-not-appear";
    for (settings, expected) in [
        (
            vec![("KAFKA_SASL_PASSWORD", secret)],
            "KAFKA_SECURITY_PROTOCOL",
        ),
        (
            vec![
                ("KAFKA_SECURITY_PROTOCOL", "SASL_SSL"),
                ("KAFKA_SASL_USERNAME", secret),
            ],
            "KAFKA_SASL_PASSWORD",
        ),
        (
            vec![
                ("KAFKA_SECURITY_PROTOCOL", "SASL_SSL"),
                ("KAFKA_SASL_MECHANISM", "unknown"),
            ],
            "KAFKA_SASL_MECHANISM",
        ),
        (
            vec![
                ("KAFKA_SECURITY_PROTOCOL", "SSL"),
                ("KAFKA_SSL_KEY_LOCATION", secret),
            ],
            "KAFKA_SSL_CERTIFICATE_LOCATION",
        ),
        (
            vec![
                ("KAFKA_SCHEMA_REGISTRY_USERNAME", "user"),
                ("KAFKA_SCHEMA_REGISTRY_PASSWORD", secret),
            ],
            "HTTPS",
        ),
        (
            vec![(
                "KAFKA_SCHEMA_REGISTRY_URL",
                "https://user:value-that-must-not-appear@localhost",
            )],
            "without credentials",
        ),
        (vec![("KAFKA_TOPIC_MODE", "invalid")], "KAFKA_TOPIC_MODE"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_kafka-data-generator"))
            .args(["run", "stock"])
            .env_clear()
            .env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
            .env("KAFKA_SCHEMA_REGISTRY_URL", "http://localhost:8081")
            .envs(settings)
            .output()
            .unwrap();
        let error = String::from_utf8(output.stderr).unwrap();
        assert!(!output.status.success() && output.stdout.is_empty());
        assert!(
            error.contains(expected) && !error.contains(secret),
            "{error}"
        );
    }
}

#[test]
fn offline_plans_match_the_trace_for_each_discovered_scenario() {
    let metadata = cli(&["describe"], &[]);
    let contract: Value = serde_json::from_slice(&metadata.stdout).unwrap();
    assert_eq!(contract["version"], env!("CARGO_PKG_VERSION"));
    for scenario in contract["scenarios"].as_array().unwrap() {
        let name = scenario.as_str().unwrap();
        let input = cli(&["example", name], &[]);
        let output = cli(&["plan", "-"], &input.stdout);
        assert!(output.status.success() && output.stderr.is_empty());
        let plan: Value = serde_json::from_slice(&output.stdout).unwrap();
        let preview = cli(&["preview", name], &[]);
        let events: Vec<_> = serde_json::Deserializer::from_slice(&preview.stdout)
            .into_iter::<Value>()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(plan["records"], events.len());
        if let Some(topics) = plan["topics"].as_array() {
            for t in topics {
                assert_eq!(
                    t["records"],
                    events.iter().filter(|e| e["topic"] == t["topic"]).count()
                );
            }
        } else {
            assert!(events.iter().all(|e| e["topic"] == plan["topic"]));
        }
        assert!(events.last().unwrap()["at_ms"].as_u64() <= plan["duration_ms"].as_u64());
        if name == "traffic" {
            assert_eq!(plan["records"], 488);
            assert_eq!(plan["duration_ms"], 20000);
        }
    }
}

#[test]
fn invalid_or_conflicting_limits_never_start_a_run() {
    for args in [
        &["run", "--repeat", "--count", "2"][..],
        &["run", "--count", "0"],
        &["run", "--count"],
        &["plan", "--repeat"],
        &["run", "checkout", "--with-consumer"],
        &["run", "payments", "--follow"],
        &["describe", "anything"],
    ] {
        let result = cli(args, &[]);
        assert!(!result.status.success() && result.stdout.is_empty());
        assert!(
            !String::from_utf8(result.stderr)
                .unwrap()
                .contains("KAFKA_BOOTSTRAP_SERVERS")
        );
    }
}

#[test]
fn broker_commands_only_produce_or_replay() {
    let output = cli(&["describe"], &[]);
    let contract: Value = serde_json::from_slice(&output.stdout).unwrap();
    let mut commands = contract["kafka"]
        .as_object()
        .unwrap()
        .keys()
        .map(|command| command.split_whitespace().next().unwrap())
        .collect::<Vec<_>>();
    commands.sort_unstable();
    assert_eq!(commands, ["replay", "run"]);
    for command in ["consume", "check"] {
        let output = cli(&[command], &[]);
        assert!(!output.status.success() && output.stdout.is_empty());
        assert!(String::from_utf8_lossy(&output.stderr).contains("unknown command"));
    }
}
