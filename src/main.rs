mod connection;
mod kafka;
mod scenario;
mod schedule;

use std::{
    env, fs,
    io::{self, Read, Write},
    num::NonZeroUsize,
    process::ExitCode,
};

use scenario::{Event, Scenario};
use serde_json::json;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const PAYMENTS: &str = include_str!("../scenarios/payments.json");
const HELP: &str = "\
Kafka Data Generator

Offline commands
  describe                   Print the machine-readable CLI contract
  plan [SCENARIO]            Validate and report one cycle as JSON
  generate COUNT [SCENARIO]  Write COUNT JSON values as JSONL without waiting
  preview [SCENARIO]         Print one cycle with at_ms, topic, key and value
  example [NAME]             Print a built-in scenario as editable JSON

Kafka commands
  run [SCENARIO]             Produce one cycle. Add --count N or --repeat
  replay [SCENARIO]          Read preview JSONL from stdin and replay its timing
  consume [SCENARIO]         Read one value. Add --count N or --follow
  check [SCENARIO]           Read one new record per topic without committing offsets

SCENARIO is payments (default), checkout, stock, traffic, benchmark, a JSON file or - for stdin.
Offline output is deterministic. A count can span multiple cycles.
Put options after the scenario. Replay reserves stdin for trace records.
Set KAFKA_BOOTSTRAP_SERVERS and, for Avro, KAFKA_SCHEMA_REGISTRY_URL.
KAFKA_SECURITY_PROTOCOL: PLAINTEXT (default), SSL, SASL_SSL or SASL_PLAINTEXT.
KAFKA_SASL_MECHANISM: PLAIN (default), SCRAM-SHA-256 or SCRAM-SHA-512.
Set KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD for SASL. For HTTPS Basic
auth use KAFKA_SCHEMA_REGISTRY_USERNAME and KAFKA_SCHEMA_REGISTRY_PASSWORD.
KAFKA_TOPIC_MODE: existing (default), create (broker defaults) or demo (local).
Set KAFKA_AUTO_REGISTER_SCHEMAS=false to require a registered Avro schema.
Override the consumer group with KAFKA_GROUP_ID.

https://github.com/conduktor/kafka-data-generator";

fn example(name: &str) -> Option<&'static str> {
    match name {
        "payments" => Some(PAYMENTS),
        "checkout" => Some(include_str!("../scenarios/checkout.json")),
        "traffic" => Some(include_str!("../scenarios/traffic.json")),
        "benchmark" => Some(include_str!("../scenarios/benchmark.json")),
        "stock" => Some(include_str!("../scenarios/stock.json")),
        _ => None,
    }
}

fn load(name: &str) -> Result<Scenario> {
    if let Some(input) = example(name) {
        return Scenario::parse(input);
    }
    let mut input = String::new();
    if name == "-" {
        io::stdin().read_to_string(&mut input)?;
    } else {
        input = fs::read_to_string(name).map_err(|err| format!("{name}: {err}"))?;
    }
    Scenario::parse(&input)
}

fn offline(out: &mut impl Write, scenario: &Scenario, limit: Limit) -> Result<()> {
    for record in scenario.records(limit, 0) {
        let scenario::Record { at, output, value } = record?;
        let topic = &scenario.outputs[output];
        if let Limit::Count(_) = limit {
            writeln!(out, "{value}")?;
        } else {
            let event = Event {
                at_ms: at.as_millis().try_into()?,
                topic: topic.topic.clone(),
                key: topic.key(&value)?,
                value,
            };
            writeln!(out, "{}", serde_json::to_string(&event)?)?;
        }
    }
    Ok(())
}

fn describe() -> serde_json::Value {
    json!({
        "version": env!("CARGO_PKG_VERSION"),
        "scenarios": ["payments", "checkout", "stock", "traffic", "benchmark"],
        "scenario_input": "name (payments by default), JSON file path, or - for stdin",
        "encodings": ["json", "avro"],
        "correlation": {
            "example": "example checkout",
            "outputs": "ordered list of topics with a key field, encoding, optional when filter and optional value template",
            "fields": "use {{source.field}} to reuse a typed field, or omit value for the full source",
            "when": "match literal source fields by equality, e.g. {\"status\":\"APPROVED\"}",
            "rate": "total Kafka records/s across outputs. --count can end within a group"
        },
        "stage_examples": serde_json::from_str::<serde_json::Value>(include_str!("../scenarios/benchmark.json")).unwrap()["stages"],
        "seed": "optional u64 per stage for reproducible random arrivals with a fixed count",
        "offline": {
            "example [NAME]": "scenario JSON",
            "plan [SCENARIO]": "validate, report duration_ms and counts per topic for one cycle",
            "generate COUNT [SCENARIO]": "JSONL values without delays",
            "preview [SCENARIO]": "one cycle as JSONL with at_ms, topic, key and value"
        },
        "kafka": {
            "run [SCENARIO] [--count N | --repeat]": "one cycle by default, JSON delivery summary on completion",
            "replay [NAME_OR_FILE]": "read JSONL trace on stdin, JSON delivery summary on completion",
            "consume [SCENARIO] [--count N | --follow]": "JSONL, one record by default, includes topic and key for multiple outputs, commits group offsets",
            "check [SCENARIO]": "one fresh record per topic without committing offsets"
        },
        "connection": {
            "brokers": "KAFKA_BOOTSTRAP_SERVERS",
            "avro_registry": "KAFKA_SCHEMA_REGISTRY_URL",
            "topic_mode": "KAFKA_TOPIC_MODE defaults to existing",
            "security_protocols": ["PLAINTEXT", "SSL", "SASL_SSL", "SASL_PLAINTEXT"],
            "sasl_mechanisms": ["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"]
        },
        "errors": "nonzero exit and diagnostics on stderr. Previous records may have been delivered"
    })
}

fn count(value: Option<String>) -> Result<NonZeroUsize> {
    value
        .ok_or("expected a count")?
        .parse()
        .map_err(|_| "count must be a positive integer".into())
}

#[derive(Clone, Copy)]
enum Limit {
    Default,
    Count(NonZeroUsize),
    Continuous,
}

fn run() -> Result<()> {
    let mut args = env::args().skip(1).peekable();
    let command = args.next().unwrap_or_else(|| "--help".into());
    let mut limit = if command == "generate" {
        Limit::Count(count(args.next())?)
    } else {
        Limit::Default
    };
    let name = if matches!(
        command.as_str(),
        "run" | "consume" | "generate" | "preview" | "plan" | "replay" | "check" | "example"
    ) && args.peek().is_some_and(|arg| !arg.starts_with("--"))
    {
        args.next().unwrap()
    } else {
        "payments".into()
    };
    if let Some(flag) = args.next() {
        limit = match (command.as_str(), flag.as_str()) {
            ("run", "--repeat") | ("consume", "--follow") => Limit::Continuous,
            ("run" | "consume", "--count") => Limit::Count(count(args.next())?),
            _ => return Err("unexpected argument, see --help".into()),
        };
    }
    if args.next().is_some() {
        return Err("too many arguments, see --help".into());
    }
    let mut out = io::stdout();
    match command.as_str() {
        "--help" | "-h" => writeln!(out, "{HELP}")?,
        "--version" | "-V" => writeln!(out, "{}", env!("CARGO_PKG_VERSION"))?,
        "describe" => writeln!(out, "{}", describe())?,
        "plan" => writeln!(out, "{}", load(&name)?.plan())?,
        "example" => write!(
            out,
            "{}",
            example(&name).ok_or("expected payments, checkout, stock, traffic or benchmark")?
        )?,
        "generate" | "preview" => offline(&mut out.lock(), &load(&name)?, limit)?,
        "replay" if name == "-" => {
            return Err("replay reads its events from stdin, use a scenario file or name".into());
        }
        "replay" => kafka::replay(&load(&name)?, io::stdin().lock())?,
        "run" => kafka::produce(&load(&name)?, limit)?,
        "consume" => kafka::consume(&load(&name)?, false, limit)?,
        "check" => kafka::consume(&load(&name)?, true, limit)?,
        _ => return Err(format!("unknown command '{command}', see --help").into()),
    }
    Ok(())
}

fn main() -> ExitCode {
    if let Err(error) = run() {
        if error
            .downcast_ref::<io::Error>()
            .is_some_and(|e| e.kind() == io::ErrorKind::BrokenPipe)
        {
            return ExitCode::SUCCESS;
        }
        eprintln!("kafka-data-generator: {error}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}
