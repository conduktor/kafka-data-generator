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
    consumer::{BaseConsumer, Consumer},
    error::RDKafkaErrorCode,
    producer::{DeliveryFuture, FutureProducer, FutureRecord},
};
use serde::Deserialize;
use serde_json::Value;

use crate::{Result, Scenario, scenario::Event, schedule};

const PARTITIONS: i32 = 3;
const TIMEOUT: Duration = Duration::from_secs(15);

fn client() -> Result<ClientConfig> {
    let mut config = ClientConfig::new();
    config.set("bootstrap.servers", env::var("KAFKA_BOOTSTRAP_SERVERS")?);
    Ok(config)
}

fn create_topic(name: &str) -> Result<()> {
    let admin: AdminClient<DefaultClientContext> = client()?.create()?;
    let topic = NewTopic::new(name, PARTITIONS, TopicReplication::Fixed(1))
        .set("segment.bytes", "8388608")
        .set("retention.bytes", "16777216");
    let opts = AdminOptions::new().request_timeout(Some(TIMEOUT));
    let result = block_on(admin.create_topics([&topic], &opts))?;
    match result.as_slice() {
        [Ok(_)] | [Err((_, RDKafkaErrorCode::TopicAlreadyExists))] => Ok(()),
        _ => Err(format!("failed to create {name}: {result:?}").into()),
    }
}

fn schema_id(topic: &str, schema: &Schema, register: bool) -> Result<u32> {
    #[derive(Deserialize)]
    struct RegisteredSchema {
        id: u32,
    }
    let registry = env::var("KAFKA_SCHEMA_REGISTRY_URL")?;
    let subject = format!("{}/subjects/{topic}-value", registry.trim_end_matches('/'));
    // Readers look up the exact schema without registering a new version.
    let url = if register {
        format!("{subject}/versions")
    } else {
        subject
    };
    let response: RegisteredSchema = ureq::post(url)
        .config()
        .timeout_global(Some(TIMEOUT))
        .build()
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

pub fn produce(scenario: &Scenario) -> Result<()> {
    let run = SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros() as u64;
    let events = schedule::deadlines(&scenario.stages, scenario.repeat)
        .enumerate()
        .map(|(n, at)| Ok((at, scenario.value(n, run, at))));
    let duration = Duration::from_secs(scenario.stages.iter().map(|s| u64::from(s.seconds)).sum());
    send(scenario, events, duration)
}

pub fn replay(scenario: &Scenario, input: impl BufRead) -> Result<()> {
    let mut previous = 0;
    let mut events = input.lines().enumerate().map(|(i, line)| {
        let event = Event::read(&line?, scenario, previous)
            .map_err(|e| format!("trace line {}: {e}", i + 1))?;
        previous = event.at_ms;
        Ok((Duration::from_millis(previous), event.value))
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
    events: impl Iterator<Item = Result<(Duration, Value)>>,
    duration: Duration,
) -> Result<()> {
    let topic = &scenario.topic;
    create_topic(topic)?;
    let schema = scenario.schema()?;
    let avro = match &schema {
        Some(s) => Some((
            s,
            GenericDatumWriter::builder(s).build()?,
            schema_id(topic, s, true)?,
        )),
        None => None,
    };
    let producer: FutureProducer = client()?
        .set("enable.idempotence", "true")
        .set("delivery.timeout.ms", TIMEOUT.as_millis().to_string())
        .create()?;
    let mut pending = Vec::new();
    let mut sent = 0;
    let mut max_delay = Duration::ZERO;
    eprintln!("Producing to {topic}");
    let start = Instant::now();
    for event in events {
        let (at, value) = event?;
        // Bound outstanding deliveries during bursts. Wait for ACKs during idle time.
        if pending.len() >= 128 || at.saturating_sub(start.elapsed()) > Duration::from_millis(10) {
            acknowledge(&mut pending)?;
        }
        if let Some(delay) = at.checked_sub(start.elapsed()) {
            sleep(delay);
        }
        let key = scenario.key(&value)?;
        let bytes = match &avro {
            Some((s, writer, id)) => encode(s, writer, *id, value)?,
            None => serde_json::to_vec(&value)?,
        };
        let record = FutureRecord::to(topic).key(&key).payload(&bytes);
        pending.push(producer.send_result(record).map_err(|(error, _)| error)?);
        max_delay = max_delay.max(start.elapsed().saturating_sub(at));
        sent += 1u64;
    }
    acknowledge(&mut pending)?;
    sleep(duration.saturating_sub(start.elapsed()));
    eprintln!(
        "Acknowledged {sent} messages in {:.3}s, maximum send delay {:.1}ms",
        start.elapsed().as_secs_f64(),
        max_delay.as_secs_f64() * 1000.0
    );
    Ok(())
}

pub fn consume(scenario: &Scenario, check: bool) -> Result<()> {
    let topic = &scenario.topic;
    let schema = scenario.schema()?;
    let avro = match &schema {
        Some(s) => Some((
            GenericDatumReader::builder(s).build()?,
            schema_id(topic, s, false)?,
        )),
        None => None,
    };
    let group = if check {
        "datagen-check".to_string()
    } else {
        env::var("KAFKA_GROUP_ID").unwrap_or_else(|_| format!("datagen-{topic}"))
    };
    let consumer: BaseConsumer = client()?
        .set("group.id", group)
        .set("enable.auto.commit", if check { "false" } else { "true" })
        .set("enable.auto.offset.store", "false")
        .set("auto.commit.interval.ms", "1000")
        .set("auto.offset.reset", "earliest")
        .create()?;
    if check {
        // Read a fresh record without joining a group or advancing support's offsets.
        let mut partitions = TopicPartitionList::new();
        let metadata = consumer.fetch_metadata(Some(topic), TIMEOUT)?;
        let info = metadata
            .topics()
            .iter()
            .find(|t| t.name() == topic)
            .filter(|t| !t.partitions().is_empty())
            .ok_or("no partitions for this topic")?;
        for partition in info.partitions() {
            partitions.add_partition_offset(topic, partition.id(), Offset::End)?;
        }
        consumer.assign(&partitions)?;
    } else {
        consumer.subscribe(&[topic])?;
    }
    loop {
        let message = consumer
            .poll(check.then_some(TIMEOUT))
            .ok_or("no new record received")??;
        let bytes = message.payload().ok_or("missing payload")?;
        let value = match &avro {
            Some((reader, id)) => decode(reader, *id, bytes)?,
            None => serde_json::from_slice(bytes)?,
        };
        if message.key() != Some(scenario.key(&value)?.as_bytes()) {
            return Err("Kafka key does not match the configured field".into());
        }
        writeln!(io::stdout().lock(), "{value}")?;
        if check {
            return Ok(());
        }
        consumer.store_offset_from_message(&message)?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn avro_round_trip_uses_the_registered_id() -> Result<()> {
        let scenario = Scenario::parse(crate::PAYMENTS)?;
        let schema = scenario.schema()?.unwrap();
        let writer = GenericDatumWriter::builder(&schema).build()?;
        let reader = GenericDatumReader::builder(&schema).build()?;
        let payment = scenario.value(0, 123, Duration::ZERO);
        let mut bytes = encode(&schema, &writer, 0x01020304, payment.clone())?;
        assert_eq!(&bytes[..5], [0, 1, 2, 3, 4]);
        assert_eq!(decode(&reader, 0x01020304, &bytes)?, payment);
        assert!(decode(&reader, 1, &bytes).is_err());
        assert!(decode(&reader, 0x01020304, &bytes[..4]).is_err());
        bytes[0] = 1;
        assert!(decode(&reader, 0x01020304, &bytes).is_err());
        Ok(())
    }
}
