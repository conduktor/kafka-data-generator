use apache_avro::{
    Schema, reader::datum::GenericDatumReader, types::Value as Datum,
    writer::datum::GenericDatumWriter,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use kafka_data_generator::{
    Result,
    schema::{Generator, MAX_SCHEMA_BYTES},
};
use prost_reflect::{DescriptorPool, DynamicMessage, SerializeOptions};
use serde_json::json;

#[path = "common/orders.rs"]
mod orders;

#[test]
fn json_constraints_hold_for_each_independently_seeded_sample() -> Result<()> {
    let schema = json!({
        "$defs": {"line": {"type":"object", "required":["qty", "price"],
            "properties":{"qty":{"type":"integer","minimum":-3,"maximum":-1},
                          "price":{"type":"number","minimum":2.5,"maximum":3}}}},
        "type":"object", "required":["id", "items", "kind", "status", "customer", "active", "empty"],
        "additionalProperties":false,
        "properties":{
            "id":{"type":"string","minLength":4,"maxLength":6},
            "items":{"type":"array","items":{"$ref":"#/$defs/line"},"minItems":2,"maxItems":4},
            "kind":{"const":"order"},
            "status":{"type":"string","enum":["open","paid"]},
            "customer":{"type":["null","integer"]},
            "active":{"type":"boolean"},
            "empty":{"type":"string","maxLength":0},
            "note":{"type":"string"}
        }
    });
    let generator = Generator::parse("json-schema", &serde_json::to_vec(&schema)?, None)?;
    for key in ["id", "kind", "status"] {
        assert!(generator.supports_key(key));
    }
    for key in ["customer", "active", "items", "empty", "note", "missing"] {
        assert!(!generator.supports_key(key));
    }
    let mut optional_seen = [false; 2];
    let mut nullable_seen = [false; 2];
    for i in 0..128 {
        let v = generator.sample(91, i)?;
        assert!((4..=6).contains(&v["id"].as_str().unwrap().len()));
        assert_eq!(v["kind"], "order");
        assert!(v["status"] == "open" || v["status"] == "paid");
        assert_eq!(v["empty"], "");
        assert!(v["active"].is_boolean());
        let items = v["items"].as_array().unwrap();
        assert!((2..=4).contains(&items.len()));
        for item in items {
            assert!((-3..=-1).contains(&item["qty"].as_i64().unwrap()));
            assert!((2.5..=3.0).contains(&item["price"].as_f64().unwrap()));
        }
        optional_seen[v.get("note").is_some() as usize] = true;
        nullable_seen[v.get("customer").unwrap().is_null() as usize] = true;
        let again = generator.sample(91, i)?;
        assert_eq!(serde_json::to_vec(&v)?, serde_json::to_vec(&again)?);
    }
    assert_eq!(optional_seen, [true; 2]);
    assert_eq!(nullable_seen, [true; 2]);
    assert_ne!(generator.sample(91, 0)?, generator.sample(92, 0)?);
    assert_ne!(generator.sample(91, 0)?, generator.sample(91, 1)?);
    Ok(())
}

#[test]
fn invalid_or_unsupported_constraints_fail_before_generation() {
    for bad in [
        json!({"type":"string","pattern":"^A"}),
        json!({"type":"array","items":{"type":"integer"},"maxItems":-1}),
        json!({"type":"integer","minimum":3,"maximum":1}),
        json!({"type":"number","minimum":"3"}),
        json!({"type":"object","required":["unknown"]}),
        json!({"type":"string","enum":[1,2]}),
        json!({"enum":[]}),
        json!({"type":"","enum":[1]}),
        json!({"type":["unsupported","null"],"const":null}),
        json!({"type":"number","minimum":9_007_199_254_740_993i64}),
        json!({"enum": (0..5000).collect::<Vec<_>>()}),
        json!({"type":"string","minLength":6,"maxLength":2}),
        json!({"$ref":"https://example.invalid/schema"}),
        json!({"$ref":"#"}),
        json!({"type":"array","items":{"type":"array","minItems":4096,"items":{"type":"integer"}},"minItems":4096}),
    ] {
        assert!(
            Generator::parse("json-schema", bad.to_string().as_bytes(), None).is_err(),
            "{bad}"
        );
    }
    assert!(Generator::parse("json-schema", &vec![b' '; MAX_SCHEMA_BYTES + 1], None).is_err());
    assert!(Generator::parse("json-schema", br#"{"type":"integer"}"#, Some("Message")).is_err());
    assert!(Generator::parse("unknown", b"", None).is_err());
}

#[test]
fn generated_avro_records_round_trip_with_the_production_writer() -> Result<()> {
    let schema = json!({
        "type":"record","name":"Sale","namespace":"shop",
        "fields":[
            {"name":"id","type":{"type":"string","logicalType":"uuid"}},
            {"name":"status","type":{"type":"enum","name":"Status","symbols":["OPEN","PAID"]}},
            {"name":"previous","type":["null","Status"]},
            {"name":"key","type":{"type":"fixed","name":"Key","size":12}},
            {"name":"data","type":"bytes"},
            {"name":"notes","type":{"type":"map","values":"string"}},
            {"name":"created","type":{"type":"long","logicalType":"timestamp-millis"}},
            {"name":"day","type":{"type":"int","logicalType":"date"}},
            {"name":"lines","type":{"type":"array","items":{"type":"record","name":"Line",
                "fields":[{"name":"count","type":"int"},{"name":"price","type":"double"}]}}},
            {"name":"extra","type":"Line"}
        ]
    });
    let generator = Generator::parse("avro", &serde_json::to_vec(&schema)?, None)?;
    let avro = Schema::parse(schema)?;
    let writer = GenericDatumWriter::builder(&avro).build()?;
    let reader = GenericDatumReader::builder(&avro).build()?;
    assert!(generator.supports_key("id"));
    assert!(!generator.supports_key("previous"));
    let mut seen = [false; 2];
    for index in 0..64 {
        let v = generator.sample(20, index)?;
        assert_eq!(v["id"].as_str().unwrap().len(), 36);
        assert_eq!(v["key"].as_str().unwrap().len(), 12);
        assert!(v["extra"]["count"].is_number());
        seen[v["previous"].is_null() as usize] = true;
        let datum = Datum::try_from(v)?.resolve(&avro)?;
        let mut bytes = Vec::new();
        writer.write_value(&mut bytes, datum.clone())?;
        assert_eq!(reader.read_value(&mut bytes.as_slice())?, datum);
    }
    assert_eq!(seen, [true; 2]);
    Ok(())
}

#[test]
fn integer_bounds_keep_full_precision_and_empty_arrays_stay_empty() -> Result<()> {
    let schema = json!({
        "type":"object", "required":["min","max","items","variable"],
        "properties":{
            "min":{"type":"integer","maximum":i64::MIN},
            "max":{"type":"integer","minimum":i64::MAX},
            "items":{"type":"array","items":{"type":"boolean"},"maxItems":0},
            "variable":{"type":"integer","minimum":i64::MIN,"maximum":i64::MAX}
        }
    });
    let generator = Generator::parse("json-schema", &serde_json::to_vec(&schema)?, None)?;
    let row = generator.sample(u64::MAX, u64::MAX)?;
    assert_eq!(row["min"], i64::MIN);
    assert_eq!(row["max"], i64::MAX);
    assert_eq!(row["items"], json!([]));
    assert!(row["variable"].is_i64());
    Ok(())
}

#[test]
fn unsupported_avro_fails_at_parse_time() {
    for schema in [
        json!({"type":"record","name":"Recursive","fields":[{"name":"next","type":["null","Recursive"]}]}),
        json!({"type":"bytes","logicalType":"decimal","precision":4,"scale":2}),
        json!({"type":"array","items":"Unknown"}),
    ] {
        assert!(
            Generator::parse("avro", schema.to_string().as_bytes(), None).is_err(),
            "{schema}"
        );
    }
}

#[test]
fn generated_protobuf_matches_the_descriptor_and_round_trips() -> Result<()> {
    let bytes = STANDARD.decode(orders::DESCRIPTOR_BASE64)?;
    let generator = Generator::parse("protobuf", &bytes, Some("shop.Order"))?;
    let pool = DescriptorPool::decode(bytes.as_slice())?;
    let desc = pool.get_message_by_name("shop.Order").unwrap();
    assert!(generator.supports_key("orderId"));
    assert!(!generator.supports_key("order_id"));
    assert!(!generator.supports_key("email"));
    assert!(!generator.supports_key("note"));
    let mut notes = [false; 2];
    let mut contacts = [false; 2];
    let mut timestamps = [false; 2];
    for i in 0..64 {
        let sample = generator.sample(10, i)?;
        assert!(sample["orderId"].as_str().unwrap().parse::<i64>()? > 0);
        assert!(sample["state"] == "PENDING" || sample["state"] == "SENT");
        assert!(!sample["counts"].as_object().unwrap().is_empty());
        assert!(!sample["items"].as_array().unwrap().is_empty());
        for item in sample["items"].as_array().unwrap() {
            assert!(!STANDARD.decode(item["sku"].as_str().unwrap())?.is_empty());
        }
        assert_ne!(sample.get("email").is_some(), sample.get("phone").is_some());
        contacts[sample.get("email").is_some() as usize] = true;
        notes[sample.get("note").is_some() as usize] = true;
        timestamps[sample.get("createdAt").is_some() as usize] = true;
        let wire = generator.encode_protobuf(&sample)?;
        assert_eq!(wire, generator.encode_protobuf(&generator.sample(10, i)?)?);
        let decoded = DynamicMessage::decode(desc.clone(), wire.as_slice())?;
        let value = decoded.serialize_with_options(
            serde_json::value::Serializer,
            &SerializeOptions::new().skip_default_fields(false),
        )?;
        assert_eq!(sample, value);
    }
    assert_eq!(notes, [true; 2]);
    assert_eq!(contacts, [true; 2]);
    assert_eq!(timestamps, [true; 2]);
    Ok(())
}

#[test]
fn protobuf_rejects_a_missing_type_bad_descriptor_or_unknown_fields() -> Result<()> {
    let bytes = STANDARD.decode(orders::DESCRIPTOR_BASE64)?;
    assert!(Generator::parse("protobuf", &bytes, None).is_err());
    assert!(Generator::parse("protobuf", &bytes, Some("missing")).is_err());
    assert!(Generator::parse("protobuf", b"syntax = \"proto3\";", Some("shop.Order")).is_err());
    let generator = Generator::parse("protobuf", &bytes, Some("shop.Order"))?;
    assert!(generator.encode_protobuf(&json!({"bad":42})).is_err());
    assert!(
        generator
            .encode_protobuf(&json!({"email":"x", "phone":"7"}))
            .is_err()
    );
    Ok(())
}
