use std::env;
use std::io::{self, BufRead, Write};
use std::thread::sleep;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use apache_avro::{Schema, reader::datum::GenericDatumReader, writer::datum::GenericDatumWriter};
use futures_executor::block_on;
use rdkafka::{
    ClientConfig, Message, Offset, TopicPartitionList,
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    consumer::{BaseConsumer, CommitMode, Consumer},
    error::RDKafkaErrorCode,
    producer::{DeliveryFuture, FutureProducer, FutureRecord},
};
use serde::Deserialize;
use serde_json::Value;

use crate::connection::{Registry, client};
use crate::{
    Limit, Result, Scenario,
    scenario::{Event, Output, Record},
    schedule,
};

const PARTITIONS: i32 = 3;
const TIMEOUT: Duration = Duration::from_secs(15);

fn create_topics(config: &ClientConfig, outputs: &[Output]) -> Result<()> {
    let mode = env::var("KAFKA_TOPIC_MODE");
    let topics = match mode.as_deref() {
        Err(env::VarError::NotPresent) | Ok("existing") => return Ok(()),
        // Ask the broker for its defaults, including the replication factor.
        Ok("create") => outputs
            .iter()
            .map(|o| NewTopic::new(&o.topic, -1, TopicReplication::Fixed(-1)))
            .collect::<Vec<_>>(),
        Ok("demo") => outputs
            .iter()
            .map(|o| {
                NewTopic::new(&o.topic, PARTITIONS, TopicReplication::Fixed(1))
                    .set("segment.bytes", "8388608")
                    .set("retention.bytes", "16777216")
            })
            .collect(),
        _ => return Err("KAFKA_TOPIC_MODE must be existing, create or demo".into()),
    };
    let admin: AdminClient<DefaultClientContext> = config.create()?;
    let opts = AdminOptions::new().request_timeout(Some(TIMEOUT));
    for result in block_on(admin.create_topics(&topics, &opts))? {
        match result {
            Ok(_) | Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
            Err((topic, error)) => return Err(format!("failed to create {topic}: {error}").into()),
        }
    }
    Ok(())
}

fn schema_id(topic: &str, schema: &Schema, register: bool) -> Result<u32> {
    #[derive(Deserialize)]
    struct RegisteredSchema {
        id: u32,
    }
    let registry = Registry::from_env(TIMEOUT)?;
    let subject = format!(
        "{}/subjects/{topic}-value",
        registry.url.trim_end_matches('/')
    );
    // Readers look up the exact schema without registering a new version.
    let url = if register {
        format!("{subject}/versions")
    } else {
        subject
    };
    let mut request = registry.agent.post(url);
    if let Some(auth) = registry.authorization {
        request = request.header("Authorization", auth);
    }
    let response: RegisteredSchema = request
        .send_json(serde_json::json!({ "schema": serde_json::to_string(schema)? }))?
        .body_mut()
        .read_json()?;
    Ok(response.id)
}

fn encode(schema: &Schema, writer: &GenericDatumWriter, id: u32, value: Value) -> Result<Vec<u8>> {
    // Schema Registry framing: magic byte, big-endian ID, then one Avro datum.
    let mut bytes = vec![0];
    bytes.extend(id.to_be_bytes());
    writer.write_value(
        &mut bytes,
        apache_avro::types::Value::try_from(value)?.resolve(schema)?,
    )?;
    Ok(bytes)
}

fn decode(reader: &GenericDatumReader, id: u32, bytes: &[u8]) -> Result<Value> {
    let Some((header, mut payload)) = bytes.split_first_chunk::<5>() else {
        return Err("invalid Schema Registry header".into());
    };
    if header[0] != 0 || header[1..] != id.to_be_bytes() {
        return Err("unexpected schema ID or magic byte".into());
    }
    Ok(reader.read_value(&mut payload)?.try_into()?)
}

fn acknowledge(pending: &mut Vec<DeliveryFuture>) -> Result<()> {
    for delivery in pending.drain(..) {
        block_on(delivery)?.map_err(|(error, _)| error)?;
    }
    Ok(())
}

pub fn produce(scenario: &Scenario, limit: Limit) -> Result<()> {
    let run = SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros() as u64;
    let events = scenario.records(limit, run);
    let duration = if matches!(limit, Limit::Default) {
        schedule::cycle(&scenario.stages).0
    } else {
        Duration::ZERO
    };
    send(scenario, events, duration)
}

pub fn replay(scenario: &Scenario, input: impl BufRead) -> Result<()> {
    let mut previous = 0;
    let mut events = input.lines().enumerate().map(|(i, line)| {
        let event = Event::read(&line?, scenario, previous)
            .map_err(|e| format!("trace line {}: {e}", i + 1))?;
        previous = event.at.as_millis().try_into()?;
        Ok(event)
    });
    let first = events.next().ok_or("empty trace")??;
    send(
        scenario,
        std::iter::once(Ok(first)).chain(events),
        Duration::ZERO,
    )
}

fn send(
    scenario: &Scenario,
    events: impl Iterator<Item = Result<Record>>,
    duration: Duration,
) -> Result<()> {
    let mut config = client()?;
    create_topics(&config, &scenario.outputs)?;
    let mut writers = Vec::with_capacity(scenario.outputs.len());
    for output in &scenario.outputs {
        writers.push(if let Some(schema) = output.schema() {
            let register = match env::var("KAFKA_AUTO_REGISTER_SCHEMAS").as_deref() {
                Err(env::VarError::NotPresent) | Ok("true") => true,
                Ok("false") => false,
                _ => return Err("KAFKA_AUTO_REGISTER_SCHEMAS must be true or false".into()),
            };
            let writer = GenericDatumWriter::builder(schema).build()?;
            let id = schema_id(&output.topic, schema, register)?;
            Some((schema, writer, id))
        } else {
            None
        });
    }
    let producer: FutureProducer = config
        .set("enable.idempotence", "true")
        .set("delivery.timeout.ms", TIMEOUT.as_millis().to_string())
        .create()?;
    let mut pending = Vec::new();
    let mut sent = vec![0u64; scenario.outputs.len()];
    let mut max_delay = Duration::ZERO;
    for output in &scenario.outputs {
        eprintln!("Producing to {}", output.topic);
    }
    let start = Instant::now();
    for event in events {
        let Record { at, output, value } = event?;
        // Bound outstanding deliveries during bursts. Wait for ACKs during idle time.
        if pending.len() >= 128 || at.saturating_sub(start.elapsed()) > Duration::from_millis(10) {
            acknowledge(&mut pending)?;
        }
        if let Some(delay) = at.checked_sub(start.elapsed()) {
            sleep(delay);
        }
        let destination = &scenario.outputs[output];
        let key = destination.key(&value)?;
        let bytes = match &writers[output] {
            Some((s, writer, id)) => encode(s, writer, *id, value)?,
            None => serde_json::to_vec(&value)?,
        };
        let record = FutureRecord::to(&destination.topic)
            .key(&key)
            .payload(&bytes);
        pending.push(producer.send_result(record).map_err(|(error, _)| error)?);
        max_delay = max_delay.max(start.elapsed().saturating_sub(at));
        sent[output] += 1;
    }
    acknowledge(&mut pending)?;
    sleep(duration.saturating_sub(start.elapsed()));
    let mut summary = serde_json::json!({
        "acknowledged": sent.iter().sum::<u64>(),
        "elapsed_ms": start.elapsed().as_millis(),
        "max_send_delay_ms": max_delay.as_micros() as f64 / 1000.0
    });
    if scenario.outputs.len() == 1 {
        summary["topic"] = Value::String(scenario.outputs[0].topic.clone());
    } else {
        summary["topics"] = scenario
            .outputs
            .iter()
            .zip(sent)
            .map(|(o, count)| (o.topic.clone(), Value::from(count)))
            .collect::<serde_json::Map<_, _>>()
            .into();
    }
    writeln!(io::stdout().lock(), "{summary}")?;
    Ok(())
}

pub fn consume(scenario: &Scenario, check: bool, limit: Limit) -> Result<()> {
    let topics: Vec<_> = scenario.outputs.iter().map(|o| o.topic.as_str()).collect();
    let mut readers = Vec::with_capacity(topics.len());
    for output in &scenario.outputs {
        readers.push(if let Some(schema) = output.schema() {
            Some((
                GenericDatumReader::builder(schema).build()?,
                schema_id(&output.topic, schema, false)?,
            ))
        } else {
            None
        });
    }
    let group = if check {
        "datagen-check".to_string()
    } else {
        env::var("KAFKA_GROUP_ID").unwrap_or_else(|_| format!("datagen-{}", topics[0]))
    };
    let mut remaining = match limit {
        Limit::Default => Some(1),
        Limit::Count(n) => Some(n.get()),
        Limit::Continuous => None,
    };
    let consumer: BaseConsumer = client()?
        .set("group.id", group)
        .set(
            "enable.auto.commit",
            if remaining.is_none() { "true" } else { "false" },
        )
        .set("enable.auto.offset.store", "false")
        .set("auto.commit.interval.ms", "1000")
        .set("auto.offset.reset", "earliest")
        .create()?;
    if check {
        // Assign directly. A health check must never join the demo group or advance its offsets.
        let mut partitions = TopicPartitionList::new();
        for topic in &topics {
            let metadata = consumer.fetch_metadata(Some(topic), TIMEOUT)?;
            let info = metadata
                .topics()
                .iter()
                .find(|t| t.name() == *topic)
                .filter(|t| !t.partitions().is_empty())
                .ok_or_else(|| format!("no partitions for topic {topic}"))?;
            for partition in info.partitions() {
                partitions.add_partition_offset(topic, partition.id(), Offset::End)?;
            }
        }
        consumer.assign(&partitions)?;
    } else {
        consumer.subscribe(&topics)?;
    }
    let mut seen = vec![false; topics.len()];
    let mut deadline = remaining.map(|_| Instant::now() + TIMEOUT);
    loop {
        // A rebalance can return None before the poll timeout expires. Keep
        // the same deadline until we receive a record, or check every topic.
        let message = loop {
            let wait = deadline.map(|end| end.saturating_duration_since(Instant::now()));
            if wait == Some(Duration::ZERO) {
                return Err("no record received within 15 seconds".into());
            }
            if let Some(result) = consumer.poll(wait) {
                break result?;
            }
        };
        let bytes = message.payload().ok_or("missing payload")?;
        let index = scenario.output_index(message.topic())?;
        if check && seen[index] {
            continue;
        }
        let value = match &readers[index] {
            Some((reader, id)) => decode(reader, *id, bytes)?,
            None => serde_json::from_slice(bytes)?,
        };
        let key = scenario.outputs[index].key(&value)?;
        if message.key() != Some(key.as_bytes()) {
            return Err("Kafka key does not match the configured field".into());
        }
        if topics.len() == 1 {
            writeln!(io::stdout().lock(), "{value}")?;
        } else {
            writeln!(
                io::stdout().lock(),
                "{}",
                serde_json::json!({"topic": message.topic(), "key": key, "value": value})
            )?;
        }
        if check {
            seen[index] = true;
            if seen.iter().all(|&ok| ok) {
                return Ok(());
            }
            continue;
        }
        consumer.store_offset_from_message(&message)?;
        deadline = remaining.map(|_| Instant::now() + TIMEOUT);
        if let Some(n) = &mut remaining {
            *n -= 1;
            if *n == 0 {
                consumer.commit_consumer_state(CommitMode::Sync)?;
                return Ok(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn avro_round_trip_uses_the_registered_id() -> Result<()> {
        let scenario = Scenario::parse(crate::PAYMENTS)?;
        let schema = scenario.outputs[0].schema().unwrap();
        let writer = GenericDatumWriter::builder(schema).build()?;
        let reader = GenericDatumReader::builder(schema).build()?;
        let payment = scenario.records(Limit::Default, 123).next().unwrap()?.value;
        let mut bytes = encode(schema, &writer, 0x01020304, payment.clone())?;
        assert_eq!(&bytes[..5], [0, 1, 2, 3, 4]);
        assert_eq!(decode(&reader, 0x01020304, &bytes)?, payment);
        assert!(decode(&reader, 1, &bytes).is_err());
        assert!(decode(&reader, 0x01020304, &bytes[..4]).is_err());
        bytes[0] = 1;
        assert!(decode(&reader, 0x01020304, &bytes).is_err());
        Ok(())
    }
}
