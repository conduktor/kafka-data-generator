use super::{Budget, Field, Node};
use crate::Result;
use apache_avro::{
    Schema,
    schema::{NamesRef, UuidSchema},
};

pub(super) fn compile(
    schema: &Schema,
    names: &NamesRef<'_>,
    namespace: Option<&str>,
    depth: usize,
    budget: &mut Budget,
) -> Result<Node> {
    budget.visit(depth)?;
    let mut child = |s| compile(s, names, namespace, depth + 1, budget);
    Ok(match schema {
        Schema::Null => Node::Literal(serde_json::Value::Null),
        Schema::Boolean => Node::Boolean,
        Schema::Int | Schema::Long => Node::Integer(1, 1_000_000),
        Schema::Float | Schema::Double => Node::Number(0.0, 1_000.0),
        Schema::String | Schema::Bytes => Node::Text(8, 16),
        Schema::Fixed(fixed) => Node::Text(fixed.size, fixed.size),
        Schema::Array(array) => Node::Array(Box::new(child(&array.items)?), 1, 3),
        Schema::Map(map) => Node::Map(Box::new(child(&map.types)?), false),
        Schema::Union(union) => {
            if union.variants().is_empty() {
                return Err("empty Avro union".into());
            }
            Node::Choice(union.variants().iter().map(child).collect::<Result<_>>()?)
        }
        Schema::Record(record) => {
            let name = record.name.fully_qualified_name(namespace);
            let mut fields = Vec::new();
            for field in &record.fields {
                budget.charge(field.name.len())?;
                let node = compile(&field.schema, names, name.namespace(), depth + 1, budget)
                    .map_err(|e| format!("Avro field {}.{}: {e}", record.name, field.name))?;
                fields.push(Field::new(&field.name, node, false));
            }
            Node::Object(fields)
        }
        Schema::Enum(enumeration) => {
            let mut choices = Vec::new();
            for symbol in &enumeration.symbols {
                budget.visit(depth + 1)?;
                budget.charge(symbol.len())?;
                choices.push(Node::Literal(symbol.as_str().into()));
            }
            if choices.is_empty() {
                return Err("empty Avro enum".into());
            }
            Node::Choice(choices)
        }
        Schema::Ref { name } => {
            let name = name.fully_qualified_name(namespace);
            child(
                names
                    .get(name.as_ref())
                    .ok_or_else(|| format!("unresolved Avro reference {name}"))?,
            )?
        }
        Schema::Date => Node::Integer(18_262, 21_914),
        Schema::TimeMillis => Node::Integer(0, 86_399_999),
        Schema::TimeMicros => Node::Integer(0, 86_399_999_999),
        Schema::TimestampMillis | Schema::LocalTimestampMillis => timestamp(1_000),
        Schema::TimestampMicros | Schema::LocalTimestampMicros => timestamp(1_000_000),
        Schema::TimestampNanos | Schema::LocalTimestampNanos => timestamp(1_000_000_000),
        Schema::Uuid(UuidSchema::String) => Node::Uuid,
        _ => return Err("unsupported Avro logical type (decimal, duration or binary UUID)".into()),
    })
}

// A fixed UTC interval keeps timestamp samples independent of the host clock.
fn timestamp(units_per_second: i64) -> Node {
    Node::Integer(
        1_577_836_800 * units_per_second,
        1_893_456_000 * units_per_second - 1,
    )
}
