use std::env;
use std::io::{self, BufRead, Write};
use std::pin::Pin;
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicBool, Ordering},
    mpsc::{self, Receiver, SyncSender},
};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::sleep;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use apache_avro::{Schema, writer::datum::GenericDatumWriter};
use futures_executor::block_on;
use rdkafka::{
    ClientConfig,
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    error::{KafkaError, RDKafkaErrorCode},
    producer::{DeliveryFuture, FutureProducer, FutureRecord},
};
use serde::Deserialize;
use serde_json::Value;

use crate::connection::{Registry, client};
use crate::{
    Limit, Result,
    metrics::Metrics,
    scenario::{Event, Record, Scenario},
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

const IN_FLIGHT: usize = 128;
const STOP_INTERVAL: Duration = Duration::from_millis(25);

// FutureProducer wakes a registered DeliveryFuture from its delivery callback.
// Timestamp that wake here, even if the publisher is asleep or busy encoding.
struct Ack {
    sent: Instant,
    latency: OnceLock<Duration>,
    changed: SyncSender<()>,
}

impl Wake for Ack {
    fn wake(self: Arc<Self>) {
        let _ = self.latency.set(self.sent.elapsed());
        // Coalesce notifications. Never block the poll thread shared by streams.
        let _ = self.changed.try_send(());
    }
}

struct Window {
    pending: Vec<(DeliveryFuture, Arc<Ack>)>,
    changed: SyncSender<()>,
    ready: Receiver<()>,
    metrics: Metrics,
}

impl Window {
    fn new() -> Self {
        let (changed, ready) = mpsc::sync_channel(1);
        Self {
            pending: Vec::with_capacity(IN_FLIGHT),
            changed,
            ready,
            metrics: Metrics::default(),
        }
    }

    fn track(&mut self, mut delivery: DeliveryFuture, sent: Instant) -> Result<()> {
        let ack = Arc::new(Ack {
            sent,
            latency: OnceLock::new(),
            changed: self.changed.clone(),
        });
        let waker = Waker::from(ack.clone());
        match Pin::new(&mut delivery).poll(&mut Context::from_waker(&waker)) {
            Poll::Pending => self.pending.push((delivery, ack)),
            Poll::Ready(result) => {
                result?.map_err(|(error, _)| error)?;
                self.metrics
                    .acknowledged(ack.latency.get().copied().unwrap_or_else(|| sent.elapsed()));
            }
        }
        Ok(())
    }

    // Only take a completed delivery, regardless of its position in the window.
    fn wait(&mut self, timeout: Duration) -> Result<()> {
        if let Some((index, latency)) = self
            .pending
            .iter()
            .enumerate()
            .find_map(|(i, (_, ack))| Some((i, *ack.latency.get()?)))
        {
            let (delivery, _) = self.pending.swap_remove(index);
            block_on(delivery)?.map_err(|(error, _)| error)?;
            self.metrics.acknowledged(latency);
        } else {
            let _ = self.ready.recv_timeout(timeout);
        }
        Ok(())
    }

    fn enqueue(
        &mut self,
        producer: &FutureProducer,
        mut record: FutureRecord<String, Vec<u8>>,
        start: Instant,
        at: Duration,
        stop: &AtomicBool,
    ) -> Result<bool> {
        let bytes = record.payload.map_or(0, Vec::len);
        let mut full_since = None;
        while !stop.load(Ordering::Relaxed) {
            let remaining = at.saturating_sub(start.elapsed());
            if !remaining.is_zero() {
                self.wait(remaining.min(STOP_INTERVAL))?;
                continue;
            }
            if self.pending.len() >= IN_FLIGHT {
                self.wait(STOP_INTERVAL)?;
                continue;
            }
            let submitted = Instant::now();
            match producer.send_result(record) {
                Ok(delivery) => {
                    self.metrics.enqueued(at, start.elapsed(), bytes);
                    self.track(delivery, submitted)?;
                    return Ok(true);
                }
                // Several publishers can share a smaller librdkafka queue.
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), retry))
                    if full_since.get_or_insert(submitted).elapsed() < TIMEOUT =>
                {
                    record = retry;
                    self.wait(Duration::from_millis(5))?;
                }
                Err((error, _)) => return Err(error.into()),
            }
        }
        Ok(false)
    }

    fn finish(mut self) -> Result<Metrics> {
        // Even when a delivery failed, let the other callbacks finish before
        // the caller stops the shared producer. Preserve the first failure.
        let mut result = Ok(());
        while !self.pending.is_empty() {
            result = result.and(self.wait(TIMEOUT));
        }
        result.map(|_| self.metrics)
    }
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
            self.scenario.duration()
        } else {
            Duration::ZERO
        };
        let result = send(
            producer,
            &self.scenario,
            &self.schema_ids,
            events,
            duration,
            None,
        )?;
        writeln!(io::stdout().lock(), "{result}")?;
        Ok(())
    }

    /// Repeat on a shared clock until stopped, then await outstanding ACKs.
    /// The schedule starts after time zero and includes the last deadline of a cycle.
    /// The caller owns stdout and receives the actual per-topic counts.
    pub fn publish_until(
        &self,
        producer: &FutureProducer,
        start: Instant,
        stop: &AtomicBool,
        duration: Option<Duration>,
    ) -> Result<Value> {
        let run = SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros() as u64;
        let events = self.scenario.records(Limit::Continuous, run).take_while(
            |event| !matches!((event, duration), (Ok(record), Some(end)) if record.at > end),
        );
        send(
            producer,
            &self.scenario,
            &self.schema_ids,
            events,
            duration.unwrap_or_default(),
            Some((start, stop)),
        )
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
    let result = send(
        &connect(scenario)?,
        scenario,
        &schema_ids(scenario)?,
        std::iter::once(Ok(first)).chain(events),
        Duration::ZERO,
        None,
    )?;
    writeln!(io::stdout().lock(), "{result}")?;
    Ok(())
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
    until: Option<(Instant, &AtomicBool)>,
) -> Result<Value> {
    let mut writers = Vec::with_capacity(scenario.outputs.len());
    for (output, ids) in scenario.outputs.iter().zip(schema_ids) {
        let mut versions = Vec::new();
        for (schema, &id) in output.schemas().zip(ids) {
            versions.push((schema, GenericDatumWriter::builder(schema).build()?, id));
        }
        writers.push(versions);
    }
    let mut window = Window::new();
    let mut sent = vec![0u64; scenario.outputs.len()];
    for output in &scenario.outputs {
        eprintln!("Producing to {}", output.topic);
    }
    let never_stop = AtomicBool::new(false);
    let (start, stop) = until.unwrap_or_else(|| (Instant::now(), &never_stop));
    for event in events {
        if stop.load(Ordering::Relaxed) {
            break;
        }
        // An overloaded bounded simulation must fail instead of spending an
        // unbounded time catching up to a rate the broker cannot accept.
        if until.is_some()
            && !duration.is_zero()
            && start.elapsed() > duration.saturating_add(TIMEOUT)
        {
            return Err("stream exceeded the requested duration by the delivery timeout".into());
        }
        let Record {
            at,
            output,
            key,
            value,
        } = event?;
        let destination = &scenario.outputs[output];
        let mut record = FutureRecord::<String, Vec<u8>>::to(&destination.topic).key(&key);
        let bytes;
        if !value.is_null() {
            let versions = &writers[output];
            bytes = if !versions.is_empty() {
                let (schema, writer, id) = &versions[sent[output] as usize % versions.len()];
                encode(schema, writer, *id, value)?
            } else if let Some(bytes) = destination.encode_protobuf(&value)? {
                bytes
            } else {
                serde_json::to_vec(&value)?
            };
            record = record.payload(&bytes);
        }
        if !window.enqueue(producer, record, start, at, stop)? {
            break;
        }
        sent[output] += 1;
    }
    let metrics = window.finish()?;
    while !stop.load(Ordering::Relaxed) {
        let remaining = duration.saturating_sub(start.elapsed());
        if remaining.is_zero() {
            break;
        }
        sleep(remaining.min(STOP_INTERVAL));
    }
    let mut summary = metrics.summary(duration, start.elapsed());
    if scenario.outputs.len() == 1 {
        summary["topic"] = Value::String(scenario.outputs[0].topic.clone());
    }
    summary["topics"] = scenario
        .outputs
        .iter()
        .zip(sent)
        .map(|(o, count)| (o.topic.clone(), Value::from(count)))
        .collect::<serde_json::Map<_, _>>()
        .into();
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::reader::datum::GenericDatumReader;
    use rdkafka::{
        mocking::MockCluster,
        producer::{DefaultProducerContext, Producer},
        types::{RDKafkaApiKey, RDKafkaRespErr},
    };

    fn broker(
        capacity: usize,
    ) -> Result<(MockCluster<'static, DefaultProducerContext>, FutureProducer)> {
        let cluster = MockCluster::new(1)?;
        cluster.create_topic("store.events", 1, 1)?;
        let mut config = ClientConfig::new();
        config
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("queue.buffering.max.messages", capacity.to_string());
        Ok((cluster, producer(config)?))
    }

    #[test]
    fn rolling_window_handles_bursts_and_a_smaller_producer_queue() -> Result<()> {
        for capacity in [8, 2 * IN_FLIGHT] {
            let (_cluster, producer) = broker(capacity)?;
            let mut window = Window::new();
            let start = Instant::now();
            let stop = AtomicBool::new(false);
            let payload = vec![17; 100];
            let count = 3 * IN_FLIGHT + 1;
            for _ in 0..count {
                let record = FutureRecord::to("store.events").payload(&payload);
                assert!(window.enqueue(&producer, record, start, Duration::ZERO, &stop)?);
                assert!(window.pending.len() <= IN_FLIGHT);
            }
            // Leave all remaining receipts uncollected well past their callback.
            producer.flush(Duration::from_secs(5))?;
            let flushed = start.elapsed().as_secs_f64() * 1000.0;
            sleep(Duration::from_millis(25));
            let result = window.finish()?.summary(Duration::ZERO, start.elapsed());
            assert_eq!(result["acknowledged"], count);
            assert_eq!(result["bytes_sent"], count * payload.len());
            assert!(result["ack_ms"]["p99"].as_f64().unwrap() <= flushed);
        }
        Ok(())
    }

    #[test]
    fn a_delivery_failure_never_counts_as_an_ack() -> Result<()> {
        let (cluster, producer) = broker(IN_FLIGHT)?;
        cluster.request_errors(
            RDKafkaApiKey::Produce,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED],
        );
        let mut window = Window::new();
        let payload = vec![1];
        let record = FutureRecord::to("store.events").payload(&payload);
        let error = window
            .enqueue(
                &producer,
                record,
                Instant::now(),
                Duration::ZERO,
                &AtomicBool::new(false),
            )
            .and_then(|_| window.finish())
            .err()
            .ok_or("failed delivery went unnoticed")?;
        assert!(matches!(
            error.downcast_ref::<KafkaError>(),
            Some(KafkaError::MessageProduction(
                RDKafkaErrorCode::TopicAuthorizationFailed
            ))
        ));
        Ok(())
    }

    #[test]
    fn shared_clock_stops_during_a_pause_and_counts_only_submitted_events() -> Result<()> {
        let (_cluster, producer) = broker(IN_FLIGHT)?;
        let mut scenario: Value = serde_json::from_str(include_str!("../scenarios/traffic.json"))?;
        scenario["stages"] = serde_json::json!([
            {"shape":"constant", "rate":4, "seconds":1},
            {"shape":"pause", "seconds":30}
        ]);
        let stream = Stream::prepare(serde_json::from_value(scenario)?)?;
        let stop = AtomicBool::new(false);
        let start = Instant::now() - Duration::from_secs(2);
        let summary = std::thread::scope(|scope| {
            scope.spawn(|| {
                sleep(Duration::from_millis(250));
                stop.store(true, Ordering::Relaxed);
            });
            stream.publish_until(&producer, start, &stop, None)
        })?;
        assert_eq!(summary["acknowledged"], 4);
        assert_eq!(summary["topic"], "store.events");
        assert_eq!(summary["topics"]["store.events"], 4);
        assert!(start.elapsed() < Duration::from_secs(10));
        Ok(())
    }

    #[test]
    fn bounded_stream_includes_the_last_deadline_and_reports_the_requested_horizon() -> Result<()> {
        let (_cluster, producer) = broker(IN_FLIGHT)?;
        let mut scenario: Value = serde_json::from_str(include_str!("../scenarios/traffic.json"))?;
        scenario["stages"] = serde_json::json!([{"shape":"constant", "rate":4, "seconds":1}]);
        let stream = Stream::prepare(serde_json::from_value(scenario)?)?;
        let duration = Duration::from_secs(2);
        let summary = stream.publish_until(
            &producer,
            Instant::now() - duration,
            &AtomicBool::new(false),
            Some(duration),
        )?;
        assert_eq!(summary["acknowledged"], 8);
        assert_eq!(summary["scheduled_ms"], 2000);
        assert_eq!(summary["target_records_per_sec"], 4.0);
        Ok(())
    }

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
