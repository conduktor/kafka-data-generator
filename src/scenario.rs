use std::{
    cmp::Reverse,
    collections::{BTreeMap, BinaryHeap},
    sync::Arc,
    time::Duration,
};

use apache_avro::Schema;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    Limit, Result,
    distribution::Variables,
    schedule::{self, Stage},
    schema::Generator,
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
    pad_to_bytes: Option<usize>,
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
    Schema {
        #[serde(default)]
        seed: u64,
        schema: Option<Value>,
        #[serde(skip)]
        generator: Option<Arc<Generator>>,
    },
    Templates {
        values: Vec<Value>,
        #[serde(default)]
        seed: u64,
        #[serde(default)]
        vars: Variables,
    },
    Lifecycle {
        steps: Vec<Step>,
        #[serde(default)]
        seed: u64,
        #[serde(default)]
        vars: Variables,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
    value: Value,
    #[serde(default)]
    after_ms: u32,
    #[serde(default)]
    delay_ms: u32,
    #[serde(default)]
    duplicates: u16,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
enum Encoding {
    Json,
    Protobuf(Proto),
    Avro {
        #[serde(deserialize_with = "parse_schema")]
        schema: Box<Schema>,
        #[serde(default, deserialize_with = "parse_revisions")]
        revisions: Vec<Schema>,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Descriptor {
    descriptor: String,
    message: String,
}

#[derive(Deserialize)]
#[serde(try_from = "Descriptor")]
struct Proto(Arc<Generator>);

impl TryFrom<Descriptor> for Proto {
    type Error = Box<dyn std::error::Error>;

    fn try_from(spec: Descriptor) -> Result<Self> {
        let bytes = STANDARD.decode(spec.descriptor)?;
        Ok(Self(Arc::new(Generator::parse(
            "protobuf",
            &bytes,
            Some(&spec.message),
        )?)))
    }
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
    routes: Vec<Route>,
    tail: Duration,
}

struct Route {
    row: usize,
    output: usize,
    tombstone: bool,
    offset: Duration,
    copies: usize,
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
            mut source,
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
            if let Some(size) = output.pad_to_bytes
                && (!output.is_json()
                    || output.key == "padding"
                    || !(1..=crate::distribution::MAX_BYTES).contains(&size)
                    || matches!(source, Source::Schema { .. }))
            {
                return Err("pad_to_bytes needs a JSON template, a key other than padding and a size from 1 to 1048576".into());
            }
            if !output.compact && !output.tombstone_when.is_empty() {
                return Err(format!("tombstone_when on '{topic}' requires compact").into());
            }
            if outputs[..i].iter().any(|o| &o.topic == topic) {
                return Err(format!("duplicate output topic '{topic}'").into());
            }
        }
        if let Source::Schema {
            schema, generator, ..
        } = &mut source
        {
            // The writer schema is also the data source. Keep a single copy in the scenario.
            let [output] = outputs.as_slice() else {
                return Err("schema sources require a single output".into());
            };
            if output.value.is_some() {
                return Err("schema sources write the full generated value".into());
            }
            let compiled = match (&output.encoding, schema.take()) {
                (Encoding::Json, Some(schema)) => Arc::new(Generator::parse(
                    "json-schema",
                    &serde_json::to_vec(&schema)?,
                    None,
                )?),
                (Encoding::Avro { schema, revisions }, None) if revisions.is_empty() => Arc::new(
                    Generator::parse("avro", &serde_json::to_vec(schema)?, None)?,
                ),
                (Encoding::Protobuf(proto), None) => proto.0.clone(),
                _ => {
                    return Err(
                        "supply source.schema for JSON, or one writer schema for Avro or Protobuf"
                            .into(),
                    );
                }
            };
            if !compiled.supports_key(&output.key) {
                return Err(format!(
                    "'{}' must always be a nonempty string or numeric key",
                    output.key
                )
                .into());
            }
            *generator = Some(compiled);
        }
        let mut routes = Vec::new();
        let mut used = vec![false; outputs.len()];
        let mut event_time = Duration::ZERO;
        let mut tail = Duration::ZERO;
        for row in 0..source.period() {
            let (offset, copies) = if let Source::Lifecycle { steps, .. } = &source {
                let step = &steps[row];
                event_time += Duration::from_millis(step.after_ms.into());
                (
                    event_time + Duration::from_millis(step.delay_ms.into()),
                    usize::from(step.duplicates) + 1,
                )
            } else {
                (Duration::ZERO, 1)
            };
            let sample = source.value(row, 0, offset)?;
            for (i, output) in outputs.iter().enumerate() {
                if !source.matches(row, &sample, &output.when)? {
                    continue;
                }
                let value = output.project(&sample, row)?;
                output.key(&value)?;
                let tombstone = !output.tombstone_when.is_empty()
                    && source.matches(row, &sample, &output.tombstone_when)?;
                if !tombstone {
                    output.encode_protobuf(&value)?;
                    for schema in output.schemas() {
                        apache_avro::types::Value::try_from(value.clone())?.resolve(schema)?;
                    }
                }
                routes.push(Route {
                    row,
                    output: i,
                    tombstone,
                    offset,
                    copies,
                });
                tail = tail.max(offset);
                used[i] = true;
            }
        }
        if let Some(i) = used.iter().position(|used| !used) {
            return Err(format!("no source values match output '{}'", outputs[i].topic).into());
        }
        if matches!(source, Source::Lifecycle { .. }) {
            let (duration, entities) = schedule::cycle(&stages);
            let copies: u128 = routes.iter().map(|r| r.copies as u128).sum();
            if entities * copies > u128::from(u64::MAX)
                || entities * source.period() as u128 > usize::MAX as u128
                || (duration + tail).as_millis() > u128::from(u64::MAX)
            {
                return Err("lifecycle exceeds the supported record count or duration".into());
            }
        }
        Ok(Self {
            outputs,
            stages,
            source,
            routes,
            tail,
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

    pub fn duration(&self) -> Duration {
        schedule::cycle(&self.stages).0 + self.tail
    }

    // Each route is a shifted copy of the entity-start schedule. Merge its
    // next delivery only, even for long delays and high entity arrival rates.
    fn lifecycle(&self, limit: Limit) -> impl Iterator<Item = (Duration, usize, usize)> {
        let mut pending = BinaryHeap::new();
        let mut streams = Vec::with_capacity(self.routes.len());
        let period = self.source.period();
        for (i, route) in self.routes.iter().enumerate() {
            let mut stream = schedule::deadlines_with_tail(&self.stages, limit, self.tail)
                .enumerate()
                .flat_map(move |(entity, start)| {
                    let index = entity * period + route.row;
                    std::iter::repeat_n((start + route.offset, index, i), route.copies)
                });
            if let Some(next) = stream.next() {
                pending.push(Reverse(next));
            }
            streams.push(stream);
        }
        let max = match limit {
            Limit::Count(n) => n.get(),
            _ => usize::MAX,
        };
        std::iter::from_fn(move || {
            let Reverse(next) = pending.pop()?;
            if let Some(following) = streams[next.2].next() {
                pending.push(Reverse(following));
            }
            Some(next)
        })
        .take(max)
    }

    pub fn records(&self, limit: Limit, run: u64) -> impl Iterator<Item = Result<Record>> {
        let mut source = Value::Null;
        let mut last = None;
        let mut lifecycle =
            matches!(self.source, Source::Lifecycle { .. }).then(|| self.lifecycle(limit));
        let mut schedule = schedule::deadlines(&self.stages, limit).enumerate();
        std::iter::from_fn(move || match &mut lifecycle {
            Some(events) => events.next(),
            None => schedule.next().map(|(n, at)| {
                let route = n % self.routes.len();
                let index = n / self.routes.len() * self.source.period() + self.routes[route].row;
                (at, index, route)
            }),
        })
        .map(move |(at, index, route)| {
            let Route {
                output, tombstone, ..
            } = self.routes[route];
            // Reuse the same source row, including its generated timestamp, across outputs.
            if last != Some(index) {
                source = self.source.value(index, run, at)?;
                last = Some(index);
            }
            let value = self.outputs[output].project(&source, index)?;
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
        let (duration, starts) = schedule::cycle(&self.stages);
        let lifecycle = matches!(self.source, Source::Lifecycle { .. });
        let period = self.routes.len() as u128;
        let mut counts = vec![0u128; self.outputs.len()];
        for (i, route) in self.routes.iter().enumerate() {
            counts[route.output] += if lifecycle {
                starts * route.copies as u128
            } else {
                starts / period + u128::from((i as u128) < starts % period)
            };
        }
        let records: u128 = counts.iter().sum();
        let mut topics: Vec<_> = self.outputs.iter().zip(counts).map(|(o,count)| json!({
            "topic": o.topic, "key": o.key, "records": count,
            "encoding": match o.encoding { Encoding::Json => "json", Encoding::Avro {..} => "avro", Encoding::Protobuf(_) => "protobuf" }
        })).collect();
        for (topic, output) in topics.iter_mut().zip(&self.outputs) {
            if let Some(size) = output.pad_to_bytes {
                topic["pad_to_bytes"] = json!(size);
            }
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
        plan["duration_ms"] = json!((duration + self.tail).as_millis());
        if lifecycle {
            plan["entities"] = json!(starts);
        }
        plan
    }
}

impl Output {
    pub fn is_json(&self) -> bool {
        matches!(self.encoding, Encoding::Json)
    }

    pub fn encode_protobuf(&self, value: &Value) -> Result<Option<Vec<u8>>> {
        match &self.encoding {
            Encoding::Protobuf(encoder) => encoder.0.encode_protobuf(value).map(Some),
            _ => Ok(None),
        }
    }

    fn project(&self, source: &Value, index: usize) -> Result<Value> {
        let mut value = match &self.value {
            None => source.clone(),
            Some(template) => {
                let mut value = template.clone();
                project(&mut value, source)?;
                value
            }
        };
        if let Some(size) = self.pad_to_bytes {
            let object = value
                .as_object_mut()
                .ok_or("pad_to_bytes requires a JSON object")?;
            if object
                .insert("padding".into(), Value::String(String::new()))
                .is_some()
            {
                return Err("pad_to_bytes reserves the padding field".into());
            }
            let used = serde_json::to_vec(&value)?.len();
            let remaining = size
                .checked_sub(used)
                .ok_or_else(|| format!("JSON value needs {used} bytes, pad_to_bytes is {size}"))?;
            let mut rng = fastrand::Rng::with_seed(index as u64);
            value["padding"] = crate::distribution::ascii(&mut rng, remaining)?.into();
        }
        Ok(value)
    }

    pub fn schemas(&self) -> impl Iterator<Item = &Schema> {
        let (first, rest): (Option<&Schema>, &[Schema]) = match &self.encoding {
            Encoding::Json | Encoding::Protobuf(_) => (None, &[]),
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
            Self::Schema { .. } => 1,
            Self::Templates { values, .. } => values.len(),
            Self::Lifecycle { steps, .. } => steps.len(),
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
                Self::Schema { .. } => false,
                Self::Payments => matches!(field.as_str(), "attempt" | "status"),
                Self::Templates { values, .. } => !values[row][field]
                    .as_str()
                    .is_some_and(|s| s.contains("{{")),
                Self::Lifecycle { steps, .. } => !steps[row].value[field]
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
    fn value(&self, n: usize, run: u64, elapsed: Duration) -> Result<Value> {
        let row = n % self.period();
        let cycle = n / self.period();
        let (template, seed, vars, step) = match self {
            Source::Payments => return Ok(payment(n, run)),
            Source::Schema {
                seed, generator, ..
            } => {
                return generator
                    .as_ref()
                    .ok_or("missing compiled schema")?
                    .sample(*seed, n as u64);
            }
            Source::Templates { values, seed, vars } => (&values[row], seed, vars, None),
            Source::Lifecycle { steps, seed, vars } => {
                (&steps[row].value, seed, vars, Some(&steps[row]))
            }
        };
        let mut value = template.clone();
        let mut sample = vars.sampler(*seed, if step.is_some() { cycle } else { n });
        render(&mut value, &mut |name| {
            if let Some(var) = name.strip_prefix("var.") {
                return sample(var);
            }
            Ok(match (name, step) {
                ("seq", _) => n.into(),
                ("cycle", _) | ("entity", Some(_)) => cycle.into(),
                ("run", _) => run.into(),
                ("elapsed_ms", _) => (elapsed.as_millis() as u64).into(),
                ("event_ms", Some(step)) => {
                    ((elapsed.as_millis() as u64) - u64::from(step.delay_ms)).into()
                }
                _ => return Err(format!("unknown source reference '{name}'").into()),
            })
        })?;
        Ok(value)
    }
}

// Full-field references retain the source type. Inline references form strings.
pub fn project(value: &mut Value, source: &Value) -> Result<()> {
    render(value, &mut |name| {
        let field = name
            .strip_prefix("source.")
            .ok_or("output references must use {{source.field}}")?;
        source
            .get(field)
            .cloned()
            .ok_or_else(|| format!("unknown source field '{field}'").into())
    })
}

fn render(value: &mut Value, resolve: &mut impl FnMut(&str) -> Result<Value>) -> Result<()> {
    match value {
        Value::Object(map) => {
            for child in map.values_mut() {
                render(child, resolve)?;
            }
        }
        Value::Array(items) => {
            for child in items {
                render(child, resolve)?;
            }
        }
        Value::String(s) if s.contains("{{") => {
            let mut rest = s.as_str();
            let mut out = String::new();
            while let Some((prefix, token)) = rest.split_once("{{") {
                let (name, suffix) = token.split_once("}}").ok_or("unclosed source reference")?;
                let v = resolve(name)?;
                if rest.len() == s.len() && prefix.is_empty() && suffix.is_empty() {
                    *value = v;
                    return Ok(());
                }
                out.push_str(prefix);
                match &v {
                    Value::String(text) => out.push_str(text),
                    Value::Bool(_) | Value::Number(_) => out.push_str(&v.to_string()),
                    _ => return Err(format!("cannot interpolate '{name}' into a string").into()),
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
        let value = scenario.source.value(3, 0, Duration::ZERO)?;
        assert_eq!(value, json!({"sku":"sku-1", "delta":-1, "sequence":3}));
        assert!(Scenario::parse(&input.replace("-1,", "false,")).is_err());
        assert!(Scenario::parse(&input.replace(r#""key": "sku""#, r#""key": "missing""#)).is_err());
        Ok(())
    }

    #[test]
    fn templates_preserve_types_and_correlate_events() -> Result<()> {
        let s = Scenario::parse(include_str!("../scenarios/traffic.json"))?;
        let a = s.source.value(2, 0, Duration::from_millis(15))?;
        let b = s.source.value(3, 0, Duration::from_millis(35))?;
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
