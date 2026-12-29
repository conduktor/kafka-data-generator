use super::{Budget, Field, Node};
use crate::Result;
use prost_reflect::{FieldDescriptor, Kind, MessageDescriptor};

pub(super) fn compile(desc: &MessageDescriptor, depth: usize, budget: &mut Budget) -> Result<Node> {
    budget.visit(depth)?;
    if desc.is_map_entry() {
        return Err("protobuf map entries cannot be used as messages".into());
    }
    // Well-known types have a special JSON representation in proto3.
    if desc.full_name() == "google.protobuf.Timestamp" {
        return Ok(Node::DateTime);
    }
    if desc.full_name().starts_with("google.protobuf.") {
        return Err(format!("unsupported protobuf well-known type {}", desc.full_name()).into());
    }
    let mut fields = Vec::new();
    for field in desc.fields() {
        if field
            .containing_oneof()
            .is_some_and(|group| !group.is_synthetic())
        {
            continue;
        }
        let node = compile_field(&field, depth + 1, budget)?;
        fields.push(Field::new(
            field.json_name(),
            node,
            field.supports_presence() && !field.is_required(),
        ));
    }
    for group in desc.oneofs().filter(|g| !g.is_synthetic()) {
        let mut choices = Vec::new();
        for field in group.fields() {
            let node = compile_field(&field, depth + 1, budget)?;
            choices.push((field.json_name().to_owned(), node));
        }
        if choices.is_empty() {
            return Err(format!("empty protobuf oneof {}", group.full_name()).into());
        }
        fields.push(Field {
            choices,
            optional: false,
        });
    }
    Ok(Node::Object(fields))
}

fn compile_field(field: &FieldDescriptor, depth: usize, budget: &mut Budget) -> Result<Node> {
    budget.visit(depth)?;
    budget.charge(field.json_name().len())?;
    if field.is_group() {
        return Err(format!("unsupported protobuf group {}", field.full_name()).into());
    }
    if field.is_map() {
        let Kind::Message(entry) = field.kind() else {
            return Err("invalid protobuf map".into());
        };
        let key = entry.get_field(1).ok_or("missing protobuf map key")?;
        let value = entry.get_field(2).ok_or("missing protobuf map value")?;
        let node = compile_field(&value, depth + 1, budget)?;
        return Ok(Node::Map(Box::new(node), key.kind() == Kind::Bool));
    }
    let node = match field.kind() {
        Kind::Double | Kind::Float => Node::Number(0.0, 1_000.0),
        Kind::Int32 | Kind::Uint32 | Kind::Sint32 | Kind::Fixed32 | Kind::Sfixed32 => {
            Node::Integer(1, 1_000_000)
        }
        Kind::Int64 | Kind::Uint64 | Kind::Sint64 | Kind::Fixed64 | Kind::Sfixed64 => {
            Node::NumericString
        }
        Kind::Bool => Node::Boolean,
        Kind::String => Node::Text(8, 16),
        // A multiple of four alphanumeric characters is a canonical base64 string.
        Kind::Bytes => Node::Text(12, 12),
        Kind::Enum(desc) => {
            let mut choices = Vec::new();
            for value in desc.values() {
                budget.visit(depth + 1)?;
                budget.charge(value.name().len())?;
                choices.push(Node::Literal(value.name().into()));
            }
            if choices.is_empty() {
                return Err(format!("empty protobuf enum {}", desc.full_name()).into());
            }
            Node::Choice(choices)
        }
        Kind::Message(desc) => compile(&desc, depth, budget)?,
    };
    Ok(if field.is_list() {
        Node::Array(Box::new(node), 1, 3)
    } else {
        node
    })
}
