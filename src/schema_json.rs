use super::{Budget, Field, Node};
use crate::Result;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

type Keywords<'a> = BTreeMap<&'a str, &'a Value>;

// Consume the constraints we implement. Reject everything else so that a
// pattern, conditional or composition can never silently produce invalid data.
pub(super) fn compile(
    doc: &Value,
    schema: &Value,
    depth: usize,
    budget: &mut Budget,
) -> Result<Node> {
    budget.visit(depth)?;
    let object = schema.as_object().ok_or("expected a JSON Schema object")?;
    let mut keys: Keywords = object
        .iter()
        .map(|(key, value)| (key.as_str(), value))
        .collect();
    for annotation in [
        "$schema",
        "$id",
        "$comment",
        "$defs",
        "definitions",
        "title",
        "description",
        "examples",
        "default",
        "deprecated",
        "readOnly",
        "writeOnly",
    ] {
        keys.remove(annotation);
    }
    let node = if let Some(reference) = keys.remove("$ref") {
        let path = reference
            .as_str()
            .and_then(|r| r.strip_prefix('#'))
            .ok_or("only local JSON Schema $ref pointers are supported")?;
        let target = doc
            .pointer(path)
            .ok_or_else(|| format!("unresolved JSON Schema $ref #{path}"))?;
        compile(doc, target, depth + 1, budget)?
    } else {
        let (kind, nullable) = match keys.remove("type") {
            Some(Value::String(name)) => (declared_type(name)?, false),
            Some(Value::Array(types)) if types.len() == 2 && types.iter().any(|v| v == "null") => {
                let name = types
                    .iter()
                    .find(|v| *v != "null")
                    .and_then(Value::as_str)
                    .ok_or("invalid nullable JSON Schema type")?;
                (declared_type(name)?, true)
            }
            Some(_) => return Err("expected a JSON Schema type or a nullable type pair".into()),
            None if keys.contains_key("properties") => ("object", false),
            None if keys.contains_key("items") => ("array", false),
            None if keys.contains_key("const") || keys.contains_key("enum") => ("", false),
            None => {
                return Err(
                    "JSON Schema requires a type, properties, items, enum, const or $ref".into(),
                );
            }
        };
        if let Some(item) = keys.remove("const") {
            literal(item, kind, nullable, depth, budget)?
        } else if let Some(values) = keys.remove("enum") {
            let values = values
                .as_array()
                .filter(|values| !values.is_empty())
                .ok_or("enum must be a nonempty array")?;
            let choices = values
                .iter()
                .map(|v| literal(v, kind, nullable, depth, budget))
                .collect::<Result<_>>()?;
            Node::Choice(choices)
        } else {
            let node = typed(kind, &mut keys, doc, depth, budget)?;
            if nullable {
                Node::Choice(vec![node, Node::Literal(Value::Null)])
            } else {
                node
            }
        }
    };
    if let Some(keyword) = keys.keys().next() {
        return Err(format!("unsupported JSON Schema keyword {keyword}").into());
    }
    Ok(node)
}

fn declared_type(name: &str) -> Result<&str> {
    match name {
        "boolean" | "integer" | "number" | "null" | "string" | "array" | "object" => Ok(name),
        _ => Err(format!("unsupported JSON Schema type {name}").into()),
    }
}

fn number_bound(value: &Value) -> Result<f64> {
    let n = value.as_f64().ok_or("expected a numeric bound")?;
    if !value.is_f64() && value.as_i64().is_none_or(|v| v.unsigned_abs() > 1 << 53) {
        return Err("number bound exceeds exact floating point precision, use type integer for signed 64-bit bounds".into());
    }
    Ok(n)
}

fn typed(
    kind: &str,
    keys: &mut Keywords<'_>,
    doc: &Value,
    depth: usize,
    budget: &mut Budget,
) -> Result<Node> {
    Ok(match kind {
        "null" => Node::Literal(Value::Null),
        "boolean" => Node::Boolean,
        "integer" => {
            let mut bound = |k| {
                keys.remove(k)
                    .map(|v| {
                        v.as_i64()
                            .ok_or("integer bounds must be signed 64-bit integers")
                    })
                    .transpose()
            };
            let min = bound("minimum")?;
            let max = bound("maximum")?;
            let low = min.unwrap_or_else(|| max.unwrap_or(1000).saturating_sub(1000));
            let high = max.unwrap_or_else(|| low.saturating_add(1000));
            if low > high {
                return Err("minimum exceeds maximum".into());
            }
            Node::Integer(low, high)
        }
        "number" => {
            let min = keys.remove("minimum").map(number_bound).transpose()?;
            let max = keys.remove("maximum").map(number_bound).transpose()?;
            let low = min.unwrap_or_else(|| max.unwrap_or(1000.0) - 1000.0);
            let high = max.unwrap_or(low + 1000.0);
            if low > high || !(high - low).is_finite() {
                return Err("invalid number bounds".into());
            }
            Node::Number(low, high)
        }
        "string" => match keys.remove("format") {
            Some(format) if format == "uuid" => Node::Uuid,
            Some(format) if format == "date-time" => Node::DateTime,
            Some(format) => {
                return Err(format!("unsupported JSON Schema string format {format}").into());
            }
            None => {
                let (min, max) = sizes(keys, "minLength", "maxLength", 8, 16)?;
                Node::Text(min, max)
            }
        },
        "object" => {
            let mut required = BTreeSet::new();
            if let Some(names) = keys.remove("required") {
                for name in names.as_array().ok_or("required must be an array")? {
                    if !required.insert(name.as_str().ok_or("required names must be strings")?) {
                        return Err("duplicate name in required".into());
                    }
                }
            }
            if keys
                .remove("additionalProperties")
                .is_some_and(|v| !v.is_boolean())
            {
                return Err("additionalProperties must be boolean".into());
            }
            let mut fields = Vec::new();
            if let Some(properties) = keys.remove("properties") {
                for (name, sub) in properties
                    .as_object()
                    .ok_or("properties must be an object")?
                {
                    budget.charge(name.len())?;
                    let node = compile(doc, sub, depth + 1, budget)
                        .map_err(|e| format!("property {name}: {e}"))?;
                    fields.push(Field::new(name, node, !required.remove(name.as_str())));
                }
            }
            if let Some(name) = required.first() {
                return Err(format!("required field {name} has no schema").into());
            }
            Node::Object(fields)
        }
        "array" => {
            let items = keys.remove("items").ok_or("array requires items")?;
            let node = compile(doc, items, depth + 1, budget)?;
            let (min, max) = sizes(keys, "minItems", "maxItems", 1, 3)?;
            if max > 4096 {
                return Err("arrays cannot exceed 4096 items".into());
            }
            Node::Array(Box::new(node), min, max)
        }
        _ => return Err(format!("unsupported JSON Schema type {kind}").into()),
    })
}

fn literal(
    value: &Value,
    kind: &str,
    nullable: bool,
    depth: usize,
    budget: &mut Budget,
) -> Result<Node> {
    budget.visit(depth + 1)?;
    let valid = match kind {
        "" => !value.is_object() && !value.is_array(),
        "null" => value.is_null(),
        "string" => value.is_string(),
        "boolean" => value.is_boolean(),
        "integer" => value.is_i64() || value.is_u64(),
        "number" => value.is_number(),
        _ => false,
    };
    if !(valid || nullable && value.is_null()) {
        return Err("enum and const require scalar values matching their declared type".into());
    }
    budget.charge(value.to_string().len())?;
    Ok(Node::Literal(value.clone()))
}

fn sizes(
    keys: &mut Keywords<'_>,
    min: &str,
    max: &str,
    default_min: usize,
    default_max: usize,
) -> Result<(usize, usize)> {
    let mut read = |key| {
        keys.remove(key)
            .map(|v| {
                v.as_u64()
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or_else(|| format!("{key} must be a nonnegative integer"))
            })
            .transpose()
    };
    let lower = read(min)?;
    let upper = read(max)?;
    let low = lower.unwrap_or_else(|| default_min.min(upper.unwrap_or(default_min)));
    let high = upper.unwrap_or_else(|| default_max.max(low));
    if low > high {
        return Err(format!("{min} exceeds {max}").into());
    }
    Ok((low, high))
}
