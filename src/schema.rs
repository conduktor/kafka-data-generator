//! Compile schemas once, then generate records independently by (seed, index).
use crate::{Result, encoding::Writer, metrics::SizeStats};
use apache_avro::{Schema, schema::ResolvedSchema};
use fastrand::Rng;
use prost_reflect::{DescriptorPool, DynamicMessage, MessageDescriptor, prost::Message};
use serde_json::Value;

#[path = "schema_avro.rs"]
mod avro;
#[path = "schema_json.rs"]
mod json;
#[path = "schema_protobuf.rs"]
mod protobuf;

pub const MAX_SCHEMA_BYTES: usize = 1 << 20;
const MAX_RECORD_BYTES: usize = 1 << 20;
const MAX_DEPTH: usize = 24;
const MAX_NODES: usize = 4096;

#[derive(Debug)]
pub struct Generator {
    root: Node,
    format: Format,
}

#[derive(Debug)]
enum Format {
    Json,
    Avro(Box<Schema>),
    Protobuf(MessageDescriptor),
}

impl Generator {
    /// Protobuf takes a FileDescriptorSet with imports and a fully qualified message name.
    pub fn parse(format: &str, bytes: &[u8], message: Option<&str>) -> Result<Self> {
        if bytes.len() > MAX_SCHEMA_BYTES {
            return Err("schema exceeds 1 MiB".into());
        }
        if message.is_some() && format != "protobuf" {
            return Err("message name applies only to protobuf".into());
        }
        let mut budget = Budget::default();
        let mut encoding = Format::Json;
        let root = match format {
            "json-schema" => {
                let schema = serde_json::from_slice(bytes)?;
                json::compile(&schema, &schema, 0, &mut budget)?
            }
            "avro" => {
                let schema = Schema::parse(serde_json::from_slice(bytes)?)?;
                let resolved = ResolvedSchema::new(&schema)?;
                let root = avro::compile(&schema, resolved.get_names(), None, 0, &mut budget)?;
                encoding = Format::Avro(Box::new(schema));
                root
            }
            "protobuf" => {
                let name = message
                    .filter(|s| !s.is_empty())
                    .ok_or("protobuf requires a message name")?;
                let pool = DescriptorPool::decode(bytes)
                    .map_err(|e| format!("invalid protobuf FileDescriptorSet (use protoc --include_imports --descriptor_set_out): {e}"))?;
                let desc = pool.get_message_by_name(name).ok_or_else(|| {
                    format!("protobuf message {name} not found in FileDescriptorSet")
                })?;
                let node = protobuf::compile(&desc, 0, &mut budget)?;
                encoding = Format::Protobuf(desc);
                node
            }
            _ => {
                return Err(format!(
                    "unknown schema format {format}, expected json-schema, avro or protobuf"
                )
                .into());
            }
        };
        if root.max_size() > MAX_RECORD_BYTES {
            return Err("schema can generate a record larger than 1 MiB".into());
        }
        Ok(Self {
            root,
            format: encoding,
        })
    }

    /// Only keys that every sample carries as a nonempty string or number are safe for routing.
    pub fn supports_key(&self, name: &str) -> bool {
        let Node::Object(fields) = &self.root else {
            return false;
        };
        fields.iter().any(|field| {
            !field.optional
                && matches!(&field.choices[..], [(key, node)] if key == name && node.is_key())
        })
    }

    pub fn sample(&self, seed: u64, index: u64) -> Result<Value> {
        let mut rng = Rng::with_seed(Rng::with_seed(seed).u64(..) ^ index);
        Ok(self.root.sample(&mut rng))
    }

    /// Sample the serialized Kafka value without a broker or Registry connection.
    pub fn sizes(&self, seed: u64, count: std::num::NonZeroUsize) -> Result<Value> {
        let writer = match &self.format {
            Format::Json => Writer::Json,
            Format::Avro(schema) => Writer::avro(schema, 0)?,
            Format::Protobuf(_) => Writer::Protobuf(self),
        };
        let mut sizes = SizeStats::default();
        for i in 0..count.get() {
            sizes.record(writer.encode(self.sample(seed, i as u64)?)?.len());
        }
        Ok(sizes.summary())
    }

    /// Encode an ordinary protobuf message, without Schema Registry framing.
    pub fn encode_protobuf(&self, value: &Value) -> Result<Vec<u8>> {
        let Format::Protobuf(desc) = &self.format else {
            return Err("encoding requires a protobuf schema".into());
        };
        Ok(DynamicMessage::deserialize(desc.clone(), value)?.encode_to_vec())
    }
}

// Bound expansion separately from source size. A short chain of named types can
// otherwise expand to exponentially many fields before the first record is sent.
#[derive(Default)]
struct Budget {
    nodes: usize,
    bytes: usize,
}

impl Budget {
    fn visit(&mut self, depth: usize) -> Result<()> {
        self.nodes += 1;
        if depth > MAX_DEPTH {
            return Err("recursive schema or nesting deeper than 24 levels".into());
        }
        if self.nodes > MAX_NODES {
            return Err("schema expands to more than 4096 nodes".into());
        }
        Ok(())
    }

    fn charge(&mut self, bytes: usize) -> Result<()> {
        self.bytes += bytes;
        if self.bytes > MAX_SCHEMA_BYTES {
            return Err("expanded schema exceeds 1 MiB".into());
        }
        Ok(())
    }
}

// An ordinary field has a single choice. One protobuf oneof contributes a
// single field slot, so two alternatives can never appear in the same sample.
#[derive(Debug)]
struct Field {
    choices: Vec<(String, Node)>,
    optional: bool,
}

impl Field {
    fn new(name: &str, node: Node, optional: bool) -> Self {
        Self {
            choices: vec![(name.to_owned(), node)],
            optional,
        }
    }
}

#[derive(Debug)]
enum Node {
    Literal(Value),
    Boolean,
    Integer(i64, i64),
    Number(f64, f64),
    Text(usize, usize),
    Uuid,
    DateTime,
    Map(Box<Node>, bool),
    NumericString,
    Choice(Vec<Node>),
    Object(Vec<Field>),
    Array(Box<Node>, usize, usize),
}

impl Node {
    fn is_key(&self) -> bool {
        match self {
            Self::Text(min, _) => *min > 0,
            Self::Integer(..)
            | Self::Number(..)
            | Self::Uuid
            | Self::DateTime
            | Self::NumericString => true,
            Self::Literal(v) => v.is_number() || v.as_str().is_some_and(|s| !s.is_empty()),
            Self::Choice(options) => options.iter().all(Self::is_key),
            _ => false,
        }
    }

    fn max_size(&self) -> usize {
        match self {
            Self::Text(_, max) => max.saturating_add(2),
            Self::Literal(v) => v.to_string().len(),
            Self::Object(fields) => fields.iter().fold(2usize, |sum, field| {
                let largest = field
                    .choices
                    .iter()
                    .map(|(name, node)| {
                        // A control character in a property name can require six JSON bytes.
                        (6 * name.len() + 4).saturating_add(node.max_size())
                    })
                    .max()
                    .unwrap_or(0);
                sum.saturating_add(largest)
            }),
            Self::Map(node, _) => node.max_size().saturating_add(16),
            Self::Array(node, _, max) => node
                .max_size()
                .saturating_add(1)
                .saturating_mul(*max)
                .saturating_add(2),
            Self::Choice(nodes) => nodes.iter().map(Self::max_size).max().unwrap_or(0),
            _ => 40,
        }
    }

    fn sample(&self, rng: &mut Rng) -> Value {
        match self {
            Self::Literal(value) => value.clone(),
            Self::Boolean => rng.bool().into(),
            Self::Integer(low, high) => rng.i64(*low..=*high).into(),
            Self::Number(low, high) => (low + rng.f64() * (high - low)).clamp(*low, *high).into(),
            Self::Text(low, high) => {
                let size = rng.usize(*low..=*high);
                Value::String((0..size).map(|_| rng.alphanumeric()).collect())
            }
            Self::Uuid => format!(
                "{:08x}-{:04x}-4{:03x}-{:04x}-{:012x}",
                rng.u32(..),
                rng.u16(..),
                rng.u16(0..4096),
                rng.u16(0x8000..0xc000),
                rng.u64(0..1 << 48)
            )
            .into(),
            Self::DateTime => format!(
                "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
                rng.u16(2020..2030),
                rng.u8(1..=12),
                rng.u8(1..=28),
                rng.u8(..24),
                rng.u8(..60),
                rng.u8(..60)
            )
            .into(),
            Self::Map(node, boolean_key) => {
                let key = if *boolean_key {
                    rng.bool().to_string()
                } else {
                    rng.u32(1..=1_000_000).to_string()
                };
                Value::Object([(key, node.sample(rng))].into_iter().collect())
            }
            Self::NumericString => rng.u32(1..=1_000_000).to_string().into(),
            Self::Choice(options) => options[rng.usize(0..options.len())].sample(rng),
            Self::Object(fields) => {
                let mut values = serde_json::Map::new();
                for field in fields {
                    if field.optional && rng.bool() {
                        continue;
                    }
                    let (name, node) = &field.choices[rng.usize(0..field.choices.len())];
                    values.insert(name.clone(), node.sample(rng));
                }
                Value::Object(values)
            }
            Self::Array(node, min, max) => Value::Array(
                (0..rng.usize(*min..=*max))
                    .map(|_| node.sample(rng))
                    .collect(),
            ),
        }
    }
}
