use base64::{Engine, engine::general_purpose::STANDARD};
use std::{
    env, fs,
    io::{self, Read, Write},
    num::NonZeroUsize,
    process::ExitCode,
};

use kafka_data_generator::{
    Limit, PAYMENTS, Result, kafka,
    scenario::{self, Event, Scenario},
};
use serde_json::json;

const HELP: &str = "\
Kafka Data Generator

Offline commands
  describe                   Print the machine-readable CLI contract
  plan [SCENARIO] [--sample N]  Validate one cycle and optionally size its first N values
  generate COUNT [SCENARIO]  Write COUNT JSON values as JSONL without waiting
  preview [SCENARIO]         Print one cycle with at_ms, topic, key and value
  example [NAME]             Print a built-in scenario as editable JSON
  from-schema FORMAT FILE    Sample Avro, JSON Schema or a Protobuf descriptor set
    FORMAT: avro | json-schema | protobuf (requires --message package.Type)
    [--seed N] [[--count N] [--sizes] | --scenario TOPIC --key FIELD]
    --sizes reports encoded value sizes offline (default 100 samples)

Kafka commands
  run [SCENARIO]             Produce one cycle. Add --count N or --repeat
  replay [SCENARIO]          Read preview JSONL from stdin and replay its timing

SCENARIO is payments (default), checkout, stock, traffic, benchmark,
distribution, sizes, lifecycle, a JSON file or - for stdin.
Offline output is deterministic. A count can span multiple cycles.
Put options after the scenario. Replay reserves stdin for trace records.
Set KAFKA_BOOTSTRAP_SERVERS and, for Avro, KAFKA_SCHEMA_REGISTRY_URL.
KAFKA_SECURITY_PROTOCOL: PLAINTEXT (default), SSL, SASL_SSL or SASL_PLAINTEXT.
KAFKA_SASL_MECHANISM: PLAIN (default), SCRAM-SHA-256 or SCRAM-SHA-512.
Set KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD for SASL. For HTTPS Basic
auth use KAFKA_SCHEMA_REGISTRY_USERNAME and KAFKA_SCHEMA_REGISTRY_PASSWORD.
KAFKA_TOPIC_MODE: existing (default), create (broker defaults) or demo (local).
Set KAFKA_AUTO_REGISTER_SCHEMAS=false to require a registered Avro schema.

https://github.com/conduktor/kafka-data-generator";

fn example(name: &str) -> Option<&'static str> {
    match name {
        "payments" => Some(PAYMENTS),
        "distribution" => Some(include_str!("../scenarios/distribution.json")),
        "sizes" => Some(include_str!("../scenarios/sizes.json")),
        "lifecycle" => Some(include_str!("../scenarios/lifecycle.json")),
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
        let scenario::Record {
            at,
            output,
            key,
            value,
        } = record?;
        let topic = &scenario.outputs[output];
        if let Limit::Count(_) = limit {
            writeln!(out, "{value}")?;
        } else {
            let event = Event {
                at_ms: at.as_millis().try_into()?,
                topic: topic.topic.clone(),
                key,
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
        "scenarios": ["payments", "checkout", "stock", "traffic", "benchmark", "distribution", "sizes", "lifecycle"],
        "scenario_input": "name (payments by default), JSON file path, or - for stdin",
        "encodings": ["json", "avro", "protobuf", "text", "binary"],
        "raw": "encoding.size generates printable text or binary data. For custom UTF-8 text, supply a string value template instead. Keys come from the source. Binary values use standard base64 in JSONL only.",
        "sizes": {"example":"example sizes", "fields":["encoding.size", "pad_to_bytes", "bytes variable size"], "unit":"bytes", "range":[1,1048576], "mix":"A fixed integer or a list of {bytes, weight} with positive integer weights. Each source index draws from the mix using source.seed."},
        "schema_formats": ["json-schema", "avro", "protobuf"],
        "protobuf": "FileDescriptorSet with imports and --message package.Type. Raw Protobuf on Kafka, JSON mapping offline",
        "pad_to_bytes": "exact JSON value size including the generated padding field. Excludes the Kafka key and headers",
        "variables": {"example": "example distribution", "types": ["uniform", "zipf", "hot", "bytes"], "seed": "source.seed, default 0"},
        "lifecycle": {"example": "example lifecycle", "rate": "entities/s", "timing": "after_ms advances event time, delay_ms delays delivery, duplicates adds identical copies"},
        "metrics": "value_bytes (count, total, min, mean, max, p50, p95, p99) before compression including Avro framing, excluding keys and headers. Tombstones count as zero. Plus records/s, target records/s, decimal MB/s and delivery latency percentiles in ms",
        "correlation": {
            "example": "example checkout",
            "outputs": "ordered list of topics with a key field, encoding, optional when filter and optional value template",
            "fields": "use {{source.field}} to reuse a typed field, or omit value for the full source",
            "when": "match literal source fields by equality, e.g. {\"status\":\"APPROVED\"}",
            "rate": "total Kafka records/s across outputs. --count can end within a group"
        },
        "compact": "set compact to true on an output. tombstone_when matches literal source fields and writes a Kafka null with the same key",
        "revisions": "add Avro schemas in encoding.revisions to rotate writer schemas in order after encoding.schema",
        "stage_examples": serde_json::from_str::<serde_json::Value>(include_str!("../scenarios/benchmark.json")).unwrap()["stages"],
        "seed": "optional u64 per stage for reproducible random arrivals with a fixed count",
        "offline": {
            "example [NAME]": "scenario JSON",
            "from-schema FORMAT FILE [--message TYPE] [--seed N] [[--count N] [--sizes] | --scenario TOPIC --key FIELD]": "JSONL samples (default one), --sizes for a value_bytes summary (default 100 samples) or a streaming scenario. FILE can be - for stdin",
            "plan [SCENARIO] [--sample N]": "validate, report duration_ms and counts per topic for one cycle. --sample measures value_bytes for up to N records from the start of the cycle",
            "generate COUNT [SCENARIO]": "JSONL values without delays",
            "preview [SCENARIO]": "one cycle as JSONL with at_ms, topic, key and value"
        },
        "kafka": {
            "run [SCENARIO] [--count N | --repeat]": "one cycle by default, JSON delivery summary on completion",
            "replay [NAME_OR_FILE]": "read JSONL trace on stdin, JSON delivery summary on completion"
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

fn from_schema(mut args: impl Iterator<Item = String>, out: &mut impl Write) -> Result<()> {
    use kafka_data_generator::schema::{Generator, MAX_SCHEMA_BYTES};
    let format = args
        .next()
        .ok_or("expected avro, json-schema or protobuf")?;
    let file = args.next().ok_or("expected a schema path or - for stdin")?;
    let (mut message, mut seed, mut samples, mut topic, mut key) = (None, None, None, None, None);
    let mut sizes = false;
    while let Some(flag) = args.next() {
        if flag == "--sizes" {
            if sizes {
                return Err("duplicate option --sizes".into());
            }
            sizes = true;
            continue;
        }
        let arg = args
            .next()
            .ok_or_else(|| format!("missing value for {flag}"))?;
        match flag.as_str() {
            "--message" if message.is_none() => message = Some(arg),
            "--seed" if seed.is_none() => seed = Some(arg.parse::<u64>()?),
            "--count" if samples.is_none() => samples = Some(count(Some(arg))?),
            "--scenario" if topic.is_none() => topic = Some(arg),
            "--key" if key.is_none() => key = Some(arg),
            _ => return Err(format!("unexpected or duplicate option {flag}").into()),
        }
    }
    if topic.is_some() != key.is_some() || (topic.is_some() && (samples.is_some() || sizes)) {
        return Err("use --count N and/or --sizes, or --scenario TOPIC --key FIELD".into());
    }
    let mut bytes = Vec::new();
    let reader: Box<dyn Read> = if file == "-" {
        Box::new(io::stdin())
    } else {
        Box::new(fs::File::open(file)?)
    };
    reader
        .take(MAX_SCHEMA_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    let generator = Generator::parse(&format, &bytes, message.as_deref())?;
    let seed = seed.unwrap_or_default();
    if sizes {
        let n = samples.unwrap_or(NonZeroUsize::new(100).unwrap());
        writeln!(
            out,
            "{}",
            json!({ "value_bytes": generator.sizes(seed, n)? })
        )?;
    } else if let Some(topic) = topic {
        let mut source = json!({"type":"schema", "seed":seed});
        let encoding = match format.as_str() {
            "json-schema" => {
                source["schema"] = serde_json::from_slice(&bytes)?;
                json!({"type":"json"})
            }
            "avro" => {
                json!({"type":"avro","schema":serde_json::from_slice::<serde_json::Value>(&bytes)?})
            }
            "protobuf" => {
                json!({"type":"protobuf","message":message,"descriptor":STANDARD.encode(&bytes)})
            }
            _ => unreachable!(),
        };
        let spec = json!({
            "topic":topic, "key": key, "source":source, "encoding":encoding,
            "stages":[{"shape":"constant", "seconds":10, "rate":10}]
        });
        let text = serde_json::to_string_pretty(&spec)?;
        Scenario::parse(&text)?;
        writeln!(out, "{text}")?;
    } else {
        for index in 0..samples.unwrap_or(NonZeroUsize::MIN).get() {
            writeln!(out, "{}", generator.sample(seed, index as u64)?)?;
        }
    }
    Ok(())
}

fn run() -> Result<()> {
    let mut args = env::args().skip(1).peekable();
    let command = args.next().unwrap_or_else(|| "--help".into());
    if command == "from-schema" {
        return from_schema(args, &mut io::stdout().lock());
    }
    let mut limit = if command == "generate" {
        Limit::Count(count(args.next())?)
    } else {
        Limit::Default
    };
    let name = if matches!(
        command.as_str(),
        "run" | "generate" | "preview" | "plan" | "replay" | "example"
    ) && args.peek().is_some_and(|arg| !arg.starts_with("--"))
    {
        args.next().unwrap()
    } else {
        "payments".into()
    };
    if let Some(flag) = args.next() {
        limit = match (command.as_str(), flag.as_str()) {
            ("run", "--repeat") => Limit::Continuous,
            ("run", "--count") => Limit::Count(count(args.next())?),
            ("plan", "--sample") => Limit::Count(count(args.next())?),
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
        "plan" => {
            let scenario = load(&name)?;
            let report = match limit {
                Limit::Count(n) => scenario.plan_with_sizes(n)?,
                _ => scenario.plan(),
            };
            writeln!(out, "{report}")?;
        }
        "example" => write!(
            out,
            "{}",
            example(&name).ok_or("unknown scenario, see describe")?
        )?,
        "generate" | "preview" => offline(&mut out.lock(), &load(&name)?, limit)?,
        "replay" if name == "-" => {
            return Err("replay reads its events from stdin, use a scenario file or name".into());
        }
        "replay" => kafka::replay(&load(&name)?, io::stdin().lock())?,
        "run" => kafka::produce(load(&name)?, limit)?,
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
