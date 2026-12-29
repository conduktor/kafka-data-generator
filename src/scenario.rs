use std::{collections::BTreeMap, time::Duration};

use apache_avro::Schema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    Limit, Result,
    schedule::{self, Stage},
};

#[derive(Deserialize)]
struct Spec {
    source: Source,
    stages: Vec<Stage>,
    #[serde(flatten)]
    routing: Routing,
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Routing {
    Single(Output),
    Multiple { outputs: Vec<Output> },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Output {
    pub topic: String,
    key: String,
    encoding: Encoding,
    #[serde(default)]
    when: BTreeMap<String, Value>,
    #[serde(default)]
    pub compact: bool,
    #[serde(default)]
    tombstone_when: BTreeMap<String, Value>,
    value: Option<Value>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
enum Source {
    Payments,
    Templates { values: Vec<Value> },
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
enum Encoding {
    Json,
    Avro {
        #[serde(deserialize_with = "parse_schema")]
        schema: Box<Schema>,
        #[serde(default, deserialize_with = "parse_revisions")]
        revisions: Vec<Schema>,
    },
}

fn parse_schema<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> std::result::Result<Box<Schema>, D::Error> {
    Schema::parse(Value::deserialize(input)?)
        .map(Box::new)
        .map_err(serde::de::Error::custom)
}

fn parse_revisions<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> std::result::Result<Vec<Schema>, D::Error> {
    Vec::<Value>::deserialize(input)?
        .into_iter()
        .map(|value| Schema::parse(value).map_err(serde::de::Error::custom))
        .collect()
}

#[derive(Deserialize)]
#[serde(try_from = "Spec")]
pub struct Scenario {
    pub outputs: Vec<Output>,
    pub stages: Vec<Stage>,
    source: Source,
    // One period of the source, independent of the duration or rate profile.
    routes: Vec<(usize, usize, bool)>,
}

pub struct Record {
    pub at: Duration,
    pub output: usize,
    pub key: String,
    pub value: Value,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Event {
    pub at_ms: u64,
    pub topic: String,
    pub key: String,
    pub value: Value,
}

impl Event {
    pub fn read(line: &str, scenario: &Scenario, previous_ms: u64) -> Result<Record> {
        let event: Self = serde_json::from_str(line)?;
        // A trace can only write to topics explicitly declared by the scenario.
        let output = scenario.output_index(&event.topic)?;
        if event.at_ms < previous_ms {
            return Err("at_ms must be nondecreasing".into());
        }
        let destination = &scenario.outputs[output];
        if event.value.is_null() {
            if event.key.is_empty() || destination.tombstone_when.is_empty() {
                return Err("undeclared tombstone or missing key".into());
            }
        } else if event.key != destination.key(&event.value)? {
            return Err("key does not match the configured field".into());
        }
        Ok(Record {
            at: Duration::from_millis(event.at_ms),
            output,
            key: event.key,
            value: event.value,
        })
    }
}

pub fn validate_topic(topic: &str) -> Result<()> {
    if topic.is_empty()
        || topic.len() > 249
        || topic == "."
        || topic == ".."
        || !topic
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
    {
        return Err(format!("invalid Kafka topic name '{topic}'").into());
    }
    Ok(())
}

impl TryFrom<Spec> for Scenario {
    type Error = Box<dyn std::error::Error>;
    fn try_from(spec: Spec) -> Result<Self> {
        let Spec {
            source,
            stages,
            routing,
        } = spec;
        schedule::validate(&stages)?;
        let outputs = match routing {
            Routing::Single(output) => vec![output],
            Routing::Multiple { outputs } => outputs,
        };
        if outputs.is_empty() || source.period() == 0 {
            return Err("at least one output and one source value are required".into());
        }
        for (i, output) in outputs.iter().enumerate() {
            let topic = &output.topic;
            validate_topic(topic)?;
            if !output.compact && !output.tombstone_when.is_empty() {
                return Err(format!("tombstone_when on '{topic}' requires compact").into());
            }
            if outputs[..i].iter().any(|o| &o.topic == topic) {
                return Err(format!("duplicate output topic '{topic}'").into());
            }
        }
        let mut routes = Vec::new();
        let mut used = vec![false; outputs.len()];
        for row in 0..source.period() {
            let sample = source.value(row, 0, Duration::ZERO);
            for (i, output) in outputs.iter().enumerate() {
                if !source.matches(row, &sample, &output.when)? {
                    continue;
                }
                let value = output.project(&sample)?;
                output.key(&value)?;
                let tombstone = !output.tombstone_when.is_empty()
                    && source.matches(row, &sample, &output.tombstone_when)?;
                if !tombstone {
                    for schema in output.schemas() {
                        apache_avro::types::Value::try_from(value.clone())?.resolve(schema)?;
                    }
                }
                routes.push((row, i, tombstone));
                used[i] = true;
            }
        }
        if let Some(i) = used.iter().position(|used| !used) {
            return Err(format!("no source values match output '{}'", outputs[i].topic).into());
        }
        Ok(Self {
            outputs,
            stages,
            source,
            routes,
        })
    }
}

impl Scenario {
    pub fn parse(input: &str) -> Result<Self> {
        Ok(serde_json::from_str(input)?)
    }

    pub fn output_index(&self, topic: &str) -> Result<usize> {
        self.outputs
            .iter()
            .position(|o| o.topic == topic)
            .ok_or_else(|| {
                if self.outputs.len() == 1 {
                    format!("expected topic {}", self.outputs[0].topic).into()
                } else {
                    format!("undeclared topic '{topic}'").into()
                }
            })
    }

    pub fn records(&self, limit: Limit, run: u64) -> impl Iterator<Item = Result<Record>> {
        let mut source = Value::Null;
        let mut last = None;
        schedule::deadlines(&self.stages, limit)
            .enumerate()
            .map(move |(n, at)| {
                let (row, output, tombstone) = self.routes[n % self.routes.len()];
                let index = n / self.routes.len() * self.source.period() + row;
                // Reuse the same source row, including its generated timestamp, across outputs.
                if last != Some(index) {
                    source = self.source.value(index, run, at);
                    last = Some(index);
                }
                let value = self.outputs[output].project(&source)?;
                let key = self.outputs[output].key(&value)?;
                Ok(Record {
                    at,
                    output,
                    key,
                    value: if tombstone { Value::Null } else { value },
                })
            })
    }

    pub fn plan(&self) -> Value {
        let (duration, records) = schedule::cycle(&self.stages);
        let period = self.routes.len() as u128;
        let mut counts = vec![0u128; self.outputs.len()];
        for (i, &(_, output, _)) in self.routes.iter().enumerate() {
            counts[output] += records / period + u128::from((i as u128) < records % period);
        }
        let mut topics: Vec<_> = self.outputs.iter().zip(counts).map(|(o,count)| json!({
            "topic": o.topic, "key": o.key, "records": count,
            "encoding": match o.encoding { Encoding::Json => "json", Encoding::Avro {..} => "avro" }
        })).collect();
        for (topic, output) in topics.iter_mut().zip(&self.outputs) {
            if output.compact {
                topic["compact"] = json!(true);
            }
            if !output.tombstone_when.is_empty() {
                topic["tombstone_when"] = json!(output.tombstone_when);
            }
            let schemas = output.schemas().count();
            if schemas > 1 {
                topic["writer_schemas"] = json!(schemas);
            }
        }
        let mut plan = if topics.len() == 1 {
            topics.remove(0)
        } else {
            json!({"topics":topics, "records":records})
        };
        plan["duration_ms"] = json!(duration.as_millis());
        plan
    }
}

impl Output {
    fn project(&self, source: &Value) -> Result<Value> {
        match &self.value {
            None => Ok(source.clone()),
            Some(template) => {
                let mut value = template.clone();
                project(&mut value, source)?;
                Ok(value)
            }
        }
    }
    pub fn schemas(&self) -> impl Iterator<Item = &Schema> {
        let (first, rest): (Option<&Schema>, &[Schema]) = match &self.encoding {
            Encoding::Json => (None, &[]),
            Encoding::Avro { schema, revisions } => (Some(schema), revisions),
        };
        first.into_iter().chain(rest)
    }

    pub fn key(&self, value: &Value) -> Result<String> {
        match &value[&self.key] {
            Value::String(s) if !s.is_empty() => Ok(s.clone()),
            Value::Number(n) => Ok(n.to_string()),
            _ => Err(format!("missing string or numeric key field '{}'", self.key).into()),
        }
    }
}

impl Source {
    fn period(&self) -> usize {
        match self {
            Self::Payments => 6,
            Self::Templates { values } => values.len(),
        }
    }

    // Conditions must be invariant across repetitions so the offline plan can
    // count records exactly without generating the entire benchmark.
    fn matches(&self, row: usize, sample: &Value, when: &BTreeMap<String, Value>) -> Result<bool> {
        let mut matches = true;
        for (field, expected) in when {
            let actual = sample
                .get(field)
                .ok_or_else(|| format!("missing condition field '{field}'"))?;
            let fixed = match self {
                Self::Payments => matches!(field.as_str(), "attempt" | "status"),
                Self::Templates { values } => !values[row][field]
                    .as_str()
                    .is_some_and(|s| s.contains("{{")),
            };
            if !fixed || actual.is_array() || actual.is_object() {
                return Err(format!("condition '{field}' must use a literal scalar field").into());
            }
            matches &= actual == expected;
        }
        Ok(matches)
    }
    pub fn value(&self, n: usize, run: u64, elapsed: Duration) -> Value {
        match self {
            Source::Payments => payment(n, run),
            Source::Templates { values } => {
                let mut value = values[n % values.len()].clone();
                render(
                    &mut value,
                    &[
                        ("{{seq}}", n as u64),
                        ("{{cycle}}", (n / values.len()) as u64),
                        ("{{run}}", run),
                        ("{{elapsed_ms}}", elapsed.as_millis() as u64),
                    ],
                );
                value
            }
        }
    }
}

// Full-field references retain the source type. Inline references form strings.
pub fn project(value: &mut Value, source: &Value) -> Result<()> {
    match value {
        Value::Object(map) => {
            for child in map.values_mut() {
                project(child, source)?;
            }
        }
        Value::Array(items) => {
            for child in items {
                project(child, source)?;
            }
        }
        Value::String(s) if s.contains("{{") => {
            let mut rest = s.as_str();
            let mut out = String::new();
            while let Some((prefix, token)) = rest.split_once("{{") {
                let (name, suffix) = token.split_once("}}").ok_or("unclosed source reference")?;
                let field = name
                    .strip_prefix("source.")
                    .ok_or("output references must use {{source.field}}")?;
                let v = source
                    .get(field)
                    .ok_or_else(|| format!("unknown source field '{field}'"))?;
                if rest.len() == s.len() && prefix.is_empty() && suffix.is_empty() {
                    *value = v.clone();
                    return Ok(());
                }
                out.push_str(prefix);
                match v {
                    Value::String(text) => out.push_str(text),
                    Value::Bool(_) | Value::Number(_) => out.push_str(&v.to_string()),
                    _ => return Err(format!("cannot interpolate '{field}' into a string").into()),
                }
                rest = suffix;
            }
            out.push_str(rest);
            *s = out;
        }
        _ => {}
    }
    Ok(())
}

fn render(value: &mut Value, vars: &[(&str, u64)]) {
    match value {
        Value::Object(map) => map.values_mut().for_each(|v| render(v, vars)),
        Value::Array(items) => items.iter_mut().for_each(|v| render(v, vars)),
        Value::String(s) => {
            for &(token, number) in vars {
                if s == token {
                    *value = number.into();
                    return;
                }
                if s.contains(token) {
                    *s = s.replace(token, &number.to_string());
                }
            }
        }
        _ => {}
    }
}

// Five orders produce six records. The declined order and its retry share a Kafka key.
fn payment(n: usize, run: u64) -> Value {
    let slot = n % 6;
    let order = (n / 6) * 5 + slot.saturating_sub(1);
    json!({
        "order_id": format!("order-{run}-{order}"),
        "email": format!("customer-{}@example.test", order % 100),
        "amount_cents": 500 + (order % 49500 * 7919) % 49500,
        "currency": "EUR",
        "attempt": if slot == 1 { 2 } else { 1 },
        "status": if slot == 0 { "DECLINED" } else { "APPROVED" },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_fifth_order_retries_with_only_attempt_and_status_changed() {
        for first in [0, 6, 12] {
            let mut declined = payment(first, 123);
            assert_eq!(declined["status"], "DECLINED");
            assert_eq!(declined["attempt"], 1);
            declined["attempt"] = json!(2);
            declined["status"] = json!("APPROVED");
            assert_eq!(declined, payment(first + 1, 123));
            for n in first + 2..first + 6 {
                let next = payment(n, 123);
                assert_eq!(next["status"], "APPROVED");
                assert_eq!(next["attempt"], 1);
                assert_ne!(next["order_id"], payment(n - 1, 123)["order_id"]);
            }
        }
    }

    #[test]
    fn replay_checks_the_topic_key_and_clock() -> Result<()> {
        let scenario = Scenario::parse(include_str!("../scenarios/traffic.json"))?;
        let row = r#"{"topic":"store.events","key":"a","at_ms":12,"value":{"session":"a"}}"#;
        assert_eq!(Event::read(row, &scenario, 12)?.at.as_millis(), 12);
        assert!(Event::read(row, &scenario, 13).is_err());
        assert!(Event::read(&row.replace("store.events", "another.topic"), &scenario, 0).is_err());
        assert!(
            Event::read(
                &row.replace(r#""session":"a""#, r#""session":"b""#),
                &scenario,
                0
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn custom_avro_checks_every_template_before_publishing() -> Result<()> {
        let input = include_str!("../scenarios/stock.json");
        let scenario = Scenario::parse(input)?;
        let value = scenario.source.value(3, 0, Duration::ZERO);
        assert_eq!(value, json!({"sku":"sku-1", "delta":-1, "sequence":3}));
        assert!(Scenario::parse(&input.replace("-1,", "false,")).is_err());
        assert!(Scenario::parse(&input.replace(r#""key": "sku""#, r#""key": "missing""#)).is_err());
        Ok(())
    }

    #[test]
    fn templates_preserve_types_and_correlate_events() -> Result<()> {
        let s = Scenario::parse(include_str!("../scenarios/traffic.json"))?;
        let a = s.source.value(2, 0, Duration::from_millis(15));
        let b = s.source.value(3, 0, Duration::from_millis(35));
        assert_eq!(a["elapsed_ms"], 15);
        assert_eq!(b["event"], "checkout");
        assert_eq!(s.outputs[0].key(&a)?, "session-1");
        assert_eq!(s.outputs[0].key(&a)?, s.outputs[0].key(&b)?);
        assert!(s.outputs[0].schemas().next().is_none());
        Ok(())
    }

    #[test]
    fn tombstones_keep_the_original_key_through_preview_and_replay() -> Result<()> {
        let mut config: Value = serde_json::from_str(include_str!("../scenarios/stock.json"))?;
        config["tombstone_when"] = json!({"delta": -1});
        assert!(Scenario::parse(&config.to_string()).is_err());
        config["compact"] = json!(true);
        let scenario = Scenario::parse(&config.to_string())?;
        let mut records = scenario.records(Limit::Default, 0);
        let update = records.next().unwrap()?;
        let delete = records.next().unwrap()?;
        assert_eq!(update.key, delete.key);
        assert!(delete.value.is_null());
        let mut trace = json!({"topic":"store.stock", "key":delete.key, "value":null, "at_ms":42});
        assert_eq!(
            Event::read(&trace.to_string(), &scenario, 0)?.key,
            update.key
        );
        let original = Scenario::parse(include_str!("../scenarios/stock.json"))?;
        assert!(Event::read(&trace.to_string(), &original, 0).is_err());
        trace["key"] = json!("");
        assert!(Event::read(&trace.to_string(), &scenario, 0).is_err());
        Ok(())
    }

    #[test]
    fn every_template_must_match_every_avro_revision() -> Result<()> {
        let mut input: Value = serde_json::from_str(include_str!("../scenarios/stock.json"))?;
        let mut revision = input["encoding"]["schema"].clone();
        revision["fields"][1]["type"] = json!("long");
        input["encoding"]["revisions"] = json!([revision]);
        let scenario = Scenario::parse(&input.to_string())?;
        assert_eq!(scenario.plan()["writer_schemas"], 2);
        input["encoding"]["revisions"][0]["fields"][1]["type"] = json!("boolean");
        assert!(Scenario::parse(&input.to_string()).is_err());
        Ok(())
    }
}
