use std::env;
use std::io::{self, BufRead, Write};
use std::thread::sleep;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use apache_avro::{Schema, writer::datum::GenericDatumWriter};
use futures_executor::block_on;
use rdkafka::{
    ClientConfig,
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    error::RDKafkaErrorCode,
    producer::{DeliveryFuture, FutureProducer, FutureRecord},
};
use serde::Deserialize;
use serde_json::Value;

use crate::connection::{Registry, client};
use crate::{
    Limit, Result,
    scenario::{Event, Record, Scenario},
    schedule,
};

const PARTITIONS: i32 = 3;
const TIMEOUT: Duration = Duration::from_secs(15);

pub fn create_topics<'a>(
    config: &ClientConfig,
    names: impl IntoIterator<Item = (&'a str, bool)>,
) -> Result<()> {
    let demo = match env::var("KAFKA_TOPIC_MODE").as_deref() {
        Err(env::VarError::NotPresent) | Ok("existing") => return Ok(()),
        Ok("create") => false,
        Ok("demo") => true,
        _ => return Err("KAFKA_TOPIC_MODE must be existing, create or demo".into()),
    };
    let topics: Vec<_> = names
        .into_iter()
        .map(|(name, compact)| {
            let mut topic = if demo {
                NewTopic::new(name, PARTITIONS, TopicReplication::Fixed(1))
                    .set("segment.bytes", "8388608")
                    .set("retention.bytes", "16777216")
            } else {
                // Ask the broker for its defaults, including the replication factor.
                NewTopic::new(name, -1, TopicReplication::Fixed(-1))
            };
            if compact {
                topic = topic.set(
                    "cleanup.policy",
                    if demo { "compact,delete" } else { "compact" },
                );
            }
            topic
        })
        .collect();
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
    // With auto-registration disabled, require the exact schema under this subject.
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

fn acknowledge(pending: &mut Vec<DeliveryFuture>) -> Result<()> {
    for delivery in pending.drain(..) {
        block_on(delivery)?.map_err(|(error, _)| error)?;
    }
    Ok(())
}

pub fn producer(mut config: ClientConfig) -> Result<FutureProducer> {
    Ok(config
        .set("enable.idempotence", "true")
        .set("delivery.timeout.ms", TIMEOUT.as_millis().to_string())
        .create()?)
}

fn connect(scenario: &Scenario) -> Result<FutureProducer> {
    let config = client()?;
    create_topics(
        &config,
        scenario
            .outputs
            .iter()
            .map(|o| (o.topic.as_str(), o.compact)),
    )?;
    producer(config)
}

pub fn produce(scenario: Scenario, limit: Limit) -> Result<()> {
    let producer = connect(&scenario)?;
    Stream::prepare(scenario)?.publish(&producer, limit)
}

/// Resolve all schema IDs before starting concurrent streams or committing offsets.
pub struct Stream {
    scenario: Scenario,
    schema_ids: Vec<Vec<u32>>,
}

impl Stream {
    pub fn prepare(scenario: Scenario) -> Result<Self> {
        let schema_ids = schema_ids(&scenario)?;
        Ok(Self {
            scenario,
            schema_ids,
        })
    }

    pub fn publish(&self, producer: &FutureProducer, limit: Limit) -> Result<()> {
        let run = SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros() as u64;
        let events = self.scenario.records(limit, run);
        let duration = if matches!(limit, Limit::Default) {
            schedule::cycle(&self.scenario.stages).0
        } else {
            Duration::ZERO
        };
        send(producer, &self.scenario, &self.schema_ids, events, duration)
    }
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
        &connect(scenario)?,
        scenario,
        &schema_ids(scenario)?,
        std::iter::once(Ok(first)).chain(events),
        Duration::ZERO,
    )
}

fn schema_ids(scenario: &Scenario) -> Result<Vec<Vec<u32>>> {
    let mut ids = Vec::with_capacity(scenario.outputs.len());
    for output in &scenario.outputs {
        let mut versions = Vec::new();
        for schema in output.schemas() {
            let register = match env::var("KAFKA_AUTO_REGISTER_SCHEMAS").as_deref() {
                Err(env::VarError::NotPresent) | Ok("true") => true,
                Ok("false") => false,
                _ => return Err("KAFKA_AUTO_REGISTER_SCHEMAS must be true or false".into()),
            };
            versions.push(schema_id(&output.topic, schema, register)?);
        }
        ids.push(versions);
    }
    Ok(ids)
}

fn send(
    producer: &FutureProducer,
    scenario: &Scenario,
    schema_ids: &[Vec<u32>],
    events: impl Iterator<Item = Result<Record>>,
    duration: Duration,
) -> Result<()> {
    let mut writers = Vec::with_capacity(scenario.outputs.len());
    for (output, ids) in scenario.outputs.iter().zip(schema_ids) {
        let mut versions = Vec::new();
        for (schema, &id) in output.schemas().zip(ids) {
            versions.push((schema, GenericDatumWriter::builder(schema).build()?, id));
        }
        writers.push(versions);
    }
    let mut pending = Vec::new();
    let mut sent = vec![0u64; scenario.outputs.len()];
    let mut max_delay = Duration::ZERO;
    for output in &scenario.outputs {
        eprintln!("Producing to {}", output.topic);
    }
    let start = Instant::now();
    for event in events {
        let Record {
            at,
            output,
            key,
            value,
        } = event?;
        // Bound outstanding deliveries during bursts. Wait for ACKs during idle time.
        if pending.len() >= 128 || at.saturating_sub(start.elapsed()) > Duration::from_millis(10) {
            acknowledge(&mut pending)?;
        }
        if let Some(delay) = at.checked_sub(start.elapsed()) {
            sleep(delay);
        }
        let destination = &scenario.outputs[output];
        let mut record = FutureRecord::<String, Vec<u8>>::to(&destination.topic).key(&key);
        let bytes;
        if !value.is_null() {
            let versions = &writers[output];
            bytes = if versions.is_empty() {
                serde_json::to_vec(&value)?
            } else {
                let (schema, writer, id) = &versions[sent[output] as usize % versions.len()];
                encode(schema, writer, *id, value)?
            };
            record = record.payload(&bytes);
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::reader::datum::GenericDatumReader;

    #[test]
    fn avro_round_trip_uses_the_registered_id() -> Result<()> {
        let scenario = Scenario::parse(crate::PAYMENTS)?;
        let schema = scenario.outputs[0].schemas().next().unwrap();
        let writer = GenericDatumWriter::builder(schema).build()?;
        let reader = GenericDatumReader::builder(schema).build()?;
        let payment = scenario.records(Limit::Default, 123).next().unwrap()?.value;
        let bytes = encode(schema, &writer, 0x01020304, payment.clone())?;
        assert_eq!(&bytes[..5], [0, 1, 2, 3, 4]);
        let decoded: Value = reader.read_value(&mut &bytes[5..])?.try_into()?;
        assert_eq!(decoded, payment);
        Ok(())
    }
}
