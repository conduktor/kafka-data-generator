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

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const PAYMENTS: &str = include_str!("../scenarios/payments.json");
const HELP: &str = "\
Kafka Data Generator

Offline commands
  generate COUNT [SCENARIO]  Write COUNT JSON values as JSONL without waiting
  preview [SCENARIO]         Print one cycle with at_ms, topic, key and value
  example [NAME]             Print a built-in scenario as editable JSON

Kafka commands
  run [SCENARIO]             Create the topic, register Avro if needed and produce
  replay [SCENARIO]          Read preview JSONL from stdin and replay its timing
  consume [SCENARIO]         Print decoded values and commit the group's offsets
  check [SCENARIO]           Read one new record without committing offsets

SCENARIO is payments (default), stock, traffic, a JSON file or - for stdin.
Offline output is deterministic. A count can span multiple cycles.
Kafka uses KAFKA_BOOTSTRAP_SERVERS (PLAINTEXT) and, for Avro,
KAFKA_SCHEMA_REGISTRY_URL (HTTP). Override the group with KAFKA_GROUP_ID.

https://github.com/conduktor/kafka-data-generator";

fn example(name: &str) -> Option<&'static str> {
    match name {
        "payments" => Some(PAYMENTS),
        "traffic" => Some(include_str!("../scenarios/traffic.json")),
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

fn offline(out: &mut impl Write, scenario: &Scenario, count: Option<NonZeroUsize>) -> Result<()> {
    let deadlines = schedule::deadlines(&scenario.stages, count.is_some());
    for (n, at) in deadlines
        .take(count.map_or(usize::MAX, NonZeroUsize::get))
        .enumerate()
    {
        let value = scenario.value(n, 0, at);
        if count.is_some() {
            writeln!(out, "{value}")?;
        } else {
            let event = Event {
                at_ms: at.as_millis().try_into()?,
                topic: scenario.topic.clone(),
                key: scenario.key(&value)?,
                value,
            };
            writeln!(out, "{}", serde_json::to_string(&event)?)?;
        }
    }
    Ok(())
}

fn run() -> Result<()> {
    let mut args = env::args().skip(1);
    let command = args.next().unwrap_or_else(|| "--help".into());
    let count = if command == "generate" {
        let raw = args.next().ok_or("generate requires a count")?;
        Some(
            raw.parse()
                .map_err(|_| "count must be a positive integer")?,
        )
    } else {
        None
    };
    let name = args.next().unwrap_or_else(|| "payments".into());
    if args.next().is_some() {
        return Err("too many arguments, see --help".into());
    }
    let mut out = io::stdout();
    match command.as_str() {
        "--help" | "-h" => writeln!(out, "{HELP}")?,
        "--version" | "-V" => writeln!(out, "{}", env!("CARGO_PKG_VERSION"))?,
        "example" => write!(
            out,
            "{}",
            example(&name).ok_or("expected payments, stock or traffic")?
        )?,
        "generate" | "preview" => offline(&mut out.lock(), &load(&name)?, count)?,
        "replay" if name == "-" => {
            return Err("replay reads its events from stdin, use a scenario file or name".into());
        }
        "replay" => kafka::replay(&load(&name)?, io::stdin().lock())?,
        "run" => kafka::produce(&load(&name)?)?,
        "consume" => kafka::consume(&load(&name)?, false)?,
        "check" => kafka::consume(&load(&name)?, true)?,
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
