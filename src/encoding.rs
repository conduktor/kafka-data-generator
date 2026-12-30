use apache_avro::{Schema, writer::datum::GenericDatumWriter};
use serde_json::Value;

use crate::{Result, scenario::Payload, schema::Generator};

pub(crate) enum Writer<'a> {
    Json,
    Protobuf(&'a Generator),
    Avro {
        schema: &'a Schema,
        writer: GenericDatumWriter<'a>,
        id: u32,
    },
    Raw,
}

impl<'a> Writer<'a> {
    pub fn avro(schema: &'a Schema, id: u32) -> Result<Self> {
        Ok(Self::Avro {
            schema,
            writer: GenericDatumWriter::builder(schema).build()?,
            id,
        })
    }

    pub fn encode(&self, value: Value) -> Result<Vec<u8>> {
        match self {
            Self::Json => Ok(serde_json::to_vec(&value)?),
            Self::Protobuf(generator) => generator.encode_protobuf(&value),
            Self::Avro { schema, writer, id } => {
                // Registry framing always uses five bytes, including when measuring
                // offline where only the width of the ID matters.
                let mut bytes = vec![0];
                bytes.extend(id.to_be_bytes());
                writer.write_value(
                    &mut bytes,
                    apache_avro::types::Value::try_from(value)?.resolve(schema)?,
                )?;
                Ok(bytes)
            }
            Self::Raw => Err("raw output requires a text or binary value".into()),
        }
    }

    pub fn payload(&self, value: Payload) -> Result<Option<Vec<u8>>> {
        Ok(match value {
            Payload::Datum(Value::Null) => None,
            Payload::Datum(v) => Some(self.encode(v)?),
            Payload::Text(s) => Some(s.into_bytes()),
            Payload::Binary(bytes) => Some(bytes),
        })
    }
}
