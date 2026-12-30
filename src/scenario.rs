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
    distribution::{ByteSize, SampleMode, Variables, ascii},
    encoding::Writer,
    metrics::SizeStats,
    schedule::{self, Stage},
    schema::Generator,
};

#[derive(Deserialize)]
struct Spec {
    source: Source,
    stages: Vec<Stage>,
    #[serde(flatten)]
    routing: serde_json::Map<String, Value>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Output {
    pub topic: String,
    key: String,
    encoding: Encoding,
    pad_to_bytes: Option<ByteSize>,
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
    Json {},
    Text {
        size: Option<ByteSize>,
    },
    Binary {
        size: ByteSize,
    },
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

pub struct Record<T = Value> {
    pub at: Duration,
    pub output: usize,
    pub key: String,
    pub value: T,
}

// Keep generated binary records out of the JSON/base64 path when publishing.
pub(crate) enum Payload {
    Datum(Value),
    Text(String),
    Binary(Vec<u8>),
}

impl Record<Payload> {
    fn preview(self) -> Record {
        Record {
            at: self.at,
            output: self.output,
            key: self.key,
            value: match self.value {
                Payload::Datum(v) => v,
                Payload::Text(text) => Value::String(text),
                Payload::Binary(bytes) => Value::String(STANDARD.encode(bytes)),
            },
        }
    }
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
        Self::decode(line, scenario, previous_ms).map(Record::preview)
    }

    pub(crate) fn decode(
        line: &str,
        scenario: &Scenario,
        previous_ms: u64,
    ) -> Result<Record<Payload>> {
        let event: Self = serde_json::from_str(line)?;
        // A trace can only write to topics explicitly declared by the scenario.
        let output = scenario.output_index(&event.topic)?;
        if event.at_ms < previous_ms {
            return Err("at_ms must be nondecreasing".into());
        }
        let destination = &scenario.outputs[output];
        let value = if event.value.is_null() {
            if event.key.is_empty() || destination.tombstone_when.is_empty() {
                return Err("undeclared tombstone or missing key".into());
            }
            Payload::Datum(Value::Null)
        } else if destination.is_raw() {
            let Value::String(text) = event.value else {
                return Err("expected a string for a text or base64 binary trace value".into());
            };
            if event.key.is_empty() {
                return Err("raw values require a nonempty Kafka key".into());
            }
            match &destination.encoding {
                Encoding::Binary { size } => {
                    let bytes = STANDARD.decode(text)?;
                    if !size.contains(bytes.len()) {
                        return Err("binary value length does not match encoding.size".into());
                    }
                    Payload::Binary(bytes)
                }
                Encoding::Text { size } => {
                    if size.as_ref().is_some_and(|s| !s.contains(text.len())) {
                        return Err("text value length does not match encoding.size".into());
                    }
                    Payload::Text(text)
                }
                _ => unreachable!(),
            }
        } else {
            if event.key != destination.key(&event.value)? {
                return Err("key does not match the configured field".into());
            }
            Payload::Datum(event.value)
        };
        Ok(Record {
            at: Duration::from_millis(event.at_ms),
            output,
            key: event.key,
            value,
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
            mut routing,
        } = spec;
        schedule::validate(&stages)?;
        // Select the shape before parsing outputs so serde reports the invalid field
        // instead of hiding the error behind an untagged routing enum.
        let outputs: Vec<Output> = match routing.remove("outputs") {
            Some(values) if routing.is_empty() => serde_json::from_value(values)?,
            Some(_) => return Err("outputs cannot be combined with single-output fields".into()),
            None => vec![serde_json::from_value(Value::Object(routing))?],
        };
        if outputs.is_empty() || source.period() == 0 {
            return Err("at least one output and one source value are required".into());
        }
        for (i, output) in outputs.iter().enumerate() {
            let topic = &output.topic;
            validate_topic(topic)?;
            if let Some(size) = &output.pad_to_bytes {
                size.validate()?;
                if !output.is_json()
                    || output.key == "padding"
                    || matches!(source, Source::Schema { .. })
                {
                    return Err(
                        "pad_to_bytes needs a JSON template and a key other than padding".into(),
                    );
                }
            }
            if let Some(size) = output.raw_size() {
                size.validate()?;
                if output.value.is_some() {
                    return Err("choose encoding.size or a text value template, not both".into());
                }
            } else if output.is_raw() && output.value.is_none() {
                return Err("text encoding requires encoding.size or a value template".into());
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
            // The writer schema is also the data source for Avro and Protobuf.
            let [output] = outputs.as_slice() else {
                return Err("schema sources require a single output".into());
            };
            if output.value.is_some() {
                return Err("schema sources write the full generated value".into());
            }
            let compiled = match (&output.encoding, schema.take()) {
                (Encoding::Json {}, Some(schema)) => Arc::new(Generator::parse(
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
            let sample = source.value(row, 0, offset, SampleMode::Validate)?;
            for (i, output) in outputs.iter().enumerate() {
                if !source.matches(row, &sample, &output.when)? {
                    continue;
                }
                let tombstone = !output.tombstone_when.is_empty()
                    && source.matches(row, &sample, &output.tombstone_when)?;
                output.validate_sample(&sample, source.seed(), row, tombstone)?;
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
        self.messages(limit, run).map(|r| r.map(Record::preview))
    }

    pub(crate) fn messages(
        &self,
        limit: Limit,
        run: u64,
    ) -> impl Iterator<Item = Result<Record<Payload>>> {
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
                source = self.source.value(index, run, at, SampleMode::Generate)?;
                last = Some(index);
            }
            let (key, value) = self.outputs[output].payload(
                &source,
                self.source.seed(),
                index,
                SampleMode::Generate,
            )?;
            Ok(Record {
                at,
                output,
                key,
                value: if tombstone {
                    Payload::Datum(Value::Null)
                } else {
                    value
                },
            })
        })
    }

    /// Measure a prefix of one cycle offline using the publication encoders.
    pub fn plan_with_sizes(&self, count: std::num::NonZeroUsize) -> Result<Value> {
        let writers = self
            .outputs
            .iter()
            .map(|o| o.writers(None))
            .collect::<Result<Vec<_>>>()?;
        let mut sent = vec![0; self.outputs.len()];
        let mut stats = SizeStats::default();
        let mut by_topic: Vec<_> = self.outputs.iter().map(|_| SizeStats::default()).collect();
        for message in self.messages(Limit::Default, 0).take(count.get()) {
            let Record { output, value, .. } = message?;
            let versions = &writers[output];
            let writer = &versions[sent[output] % versions.len()];
            let len = writer.payload(value)?.map_or(0, |v| v.len());
            stats.record(len);
            if self.outputs.len() > 1 {
                by_topic[output].record(len);
            }
            sent[output] += 1;
        }
        let mut plan = self.plan();
        plan["value_bytes"] = stats.summary();
        if let Some(topics) = plan.get_mut("topics").and_then(Value::as_array_mut) {
            for (topic, sizes) in topics.iter_mut().zip(by_topic) {
                topic["value_bytes"] = sizes.summary();
            }
        }
        Ok(plan)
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
        let mut topics: Vec<_> = self
            .outputs
            .iter()
            .zip(counts)
            .map(|(o, count)| {
                json!({
                    "topic": o.topic, "key": o.key, "records": count,
                    "encoding": match o.encoding {
                        Encoding::Json {} => "json",
                        Encoding::Avro {..} => "avro",
                        Encoding::Protobuf(_) => "protobuf",
                        Encoding::Text {..} => "text",
                        Encoding::Binary {..} => "binary",
                    }
                })
            })
            .collect();
        for (topic, output) in topics.iter_mut().zip(&self.outputs) {
            if let Some(size) = &output.pad_to_bytes {
                topic["pad_to_bytes"] = json!(size);
            }
            if let Some(size) = output.raw_size() {
                topic["size"] = json!(size);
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
    pub(crate) fn writers(&self, ids: Option<&[u32]>) -> Result<Vec<Writer<'_>>> {
        Ok(match &self.encoding {
            Encoding::Json {} => vec![Writer::Json],
            Encoding::Protobuf(proto) => vec![Writer::Protobuf(&proto.0)],
            Encoding::Binary { .. } | Encoding::Text { .. } => vec![Writer::Raw],
            Encoding::Avro { .. } => self
                .schemas()
                .enumerate()
                .map(|(i, schema)| Writer::avro(schema, ids.map_or(0, |ids| ids[i])))
                .collect::<Result<_>>()?,
        })
    }

    pub fn is_json(&self) -> bool {
        matches!(self.encoding, Encoding::Json {})
    }

    pub fn encode_protobuf(&self, value: &Value) -> Result<Option<Vec<u8>>> {
        match &self.encoding {
            Encoding::Protobuf(encoder) => encoder.0.encode_protobuf(value).map(Some),
            _ => Ok(None),
        }
    }

    fn is_raw(&self) -> bool {
        matches!(
            self.encoding,
            Encoding::Text { .. } | Encoding::Binary { .. }
        )
    }

    fn raw_size(&self) -> Option<&ByteSize> {
        match &self.encoding {
            Encoding::Text { size } => size.as_ref(),
            Encoding::Binary { size } => Some(size),
            _ => None,
        }
    }

    fn validate_sample(
        &self,
        sample: &Value,
        seed: u64,
        index: usize,
        tombstone: bool,
    ) -> Result<()> {
        // No need to materialize a sized buffer just to validate its key.
        if self.raw_size().is_some() {
            self.key(sample)?;
            return Ok(());
        }
        let (_, payload) = self.payload(sample, seed, index, SampleMode::Validate)?;
        if !tombstone && let Payload::Datum(value) = payload {
            self.encode_protobuf(&value)?;
            for schema in self.schemas() {
                apache_avro::types::Value::try_from(value.clone())?.resolve(schema)?;
            }
        }
        Ok(())
    }

    fn payload(
        &self,
        source: &Value,
        seed: u64,
        index: usize,
        mode: SampleMode,
    ) -> Result<(String, Payload)> {
        // Address the record by its source index, so delays, retries and fan-out
        // never change which length was drawn or move the key distribution.
        let rng =
            || fastrand::Rng::with_seed(fastrand::Rng::with_seed(seed).u64(..) ^ index as u64);
        if let Some(size) = self.raw_size() {
            let key = self.key(source)?;
            let mut rng = rng();
            let len = size.sample(&mut rng);
            let payload = if matches!(self.encoding, Encoding::Binary { .. }) {
                let mut bytes = vec![0; len];
                rng.fill(&mut bytes);
                Payload::Binary(bytes)
            } else {
                Payload::Text(ascii(&mut rng, len)?)
            };
            return Ok((key, payload));
        }
        let mut value = match &self.value {
            None => source.clone(),
            Some(template) => {
                let mut value = template.clone();
                project(&mut value, source)?;
                value
            }
        };
        if self.is_raw() {
            let Value::String(text) = value else {
                return Err("text value must render a string".into());
            };
            return Ok((self.key(source)?, Payload::Text(text)));
        }
        if let Some(sizes) = &self.pad_to_bytes {
            let mut rng = rng();
            let size = match mode {
                SampleMode::Validate => sizes.minimum(),
                SampleMode::Generate => sizes.sample(&mut rng),
            };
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
            if mode == SampleMode::Generate {
                value["padding"] = ascii(&mut rng, remaining)?.into();
            }
        }
        Ok((self.key(&value)?, Payload::Datum(value)))
    }

    pub fn schemas(&self) -> impl Iterator<Item = &Schema> {
        let (first, rest): (Option<&Schema>, &[Schema]) = match &self.encoding {
            Encoding::Avro { schema, revisions } => (Some(schema), revisions),
            _ => (None, &[]),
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
    fn seed(&self) -> u64 {
        match self {
            Self::Payments => 0,
            Self::Schema { seed, .. }
            | Self::Templates { seed, .. }
            | Self::Lifecycle { seed, .. } => *seed,
        }
    }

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
    fn value(&self, n: usize, run: u64, elapsed: Duration, mode: SampleMode) -> Result<Value> {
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
        let mut sample = vars.sampler(*seed, if step.is_some() { cycle } else { n }, mode);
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
        let value = scenario
            .source
            .value(3, 0, Duration::ZERO, SampleMode::Generate)?;
        assert_eq!(value, json!({"sku":"sku-1", "delta":-1, "sequence":3}));
        assert!(Scenario::parse(&input.replace("-1,", "false,")).is_err());
        assert!(Scenario::parse(&input.replace(r#""key": "sku""#, r#""key": "missing""#)).is_err());
        Ok(())
    }

    #[test]
    fn templates_preserve_types_and_correlate_events() -> Result<()> {
        let s = Scenario::parse(include_str!("../scenarios/traffic.json"))?;
        let a = s
            .source
            .value(2, 0, Duration::from_millis(15), SampleMode::Generate)?;
        let b = s
            .source
            .value(3, 0, Duration::from_millis(35), SampleMode::Generate)?;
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
