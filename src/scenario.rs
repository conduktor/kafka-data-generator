use std::time::Duration;

use apache_avro::Schema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    Result,
    schedule::{self, Stage},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scenario {
    pub topic: String,
    key: String,
    source: Source,
    encoding: Encoding,
    pub stages: Vec<Stage>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
enum Source {
    Payments,
    Templates { values: Vec<Value> },
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
enum Encoding {
    Json,
    Avro { schema: Value },
}

// A trace keeps the routing information visible. Replay checks it against the
// selected scenario so input cannot redirect writes to a different topic.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Event {
    pub at_ms: u64,
    pub topic: String,
    pub key: String,
    pub value: Value,
}

impl Event {
    pub fn read(line: &str, scenario: &Scenario, previous_ms: u64) -> Result<Self> {
        let event: Self = serde_json::from_str(line)?;
        if event.topic != scenario.topic {
            return Err(format!("expected topic {}", scenario.topic).into());
        }
        if event.at_ms < previous_ms {
            return Err("at_ms must be nondecreasing".into());
        }
        if event.key != scenario.key(&event.value)? {
            return Err("key does not match the configured field".into());
        }
        Ok(event)
    }
}

impl Scenario {
    pub fn parse(input: &str) -> Result<Self> {
        let scenario: Self = serde_json::from_str(input)?;
        schedule::validate(&scenario.stages)?;
        let topic = &scenario.topic;
        if topic.is_empty()
            || topic.len() > 249
            || topic == "."
            || topic == ".."
            || !topic
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
        {
            return Err("invalid Kafka topic name".into());
        }
        let count = match &scenario.source {
            Source::Payments => 6,
            Source::Templates { values } if values.is_empty() => {
                return Err("empty payload list".into());
            }
            Source::Templates { values } => values.len(),
        };
        // Validate every template before touching either Kafka or Schema Registry.
        let schema = scenario.schema()?;
        for n in 0..count {
            let value = scenario.value(n, 0, Duration::ZERO);
            scenario.key(&value)?;
            if let Some(schema) = &schema {
                apache_avro::types::Value::try_from(value)?.resolve(schema)?;
            }
        }
        Ok(scenario)
    }

    pub fn plan(&self) -> Value {
        let (duration, records) = schedule::cycle(&self.stages);
        json!({
            "topic": self.topic, "key": self.key,
            "encoding": match self.encoding { Encoding::Json => "json", Encoding::Avro {..} => "avro" },
            "duration_ms": duration.as_millis(), "records": records
        })
    }

    pub fn schema(&self) -> Result<Option<Schema>> {
        match &self.encoding {
            Encoding::Json => Ok(None),
            Encoding::Avro { schema } => Ok(Some(Schema::parse(schema.clone())?)),
        }
    }

    pub fn key(&self, value: &Value) -> Result<String> {
        match &value[&self.key] {
            Value::String(s) if !s.is_empty() => Ok(s.clone()),
            Value::Number(n) => Ok(n.to_string()),
            _ => Err(format!("missing string or numeric key field '{}'", self.key).into()),
        }
    }

    pub fn value(&self, n: usize, run: u64, elapsed: Duration) -> Value {
        match &self.source {
            Source::Payments => payment(n, run),
            Source::Templates { values } => {
                let mut value = values[n % values.len()].clone();
                render(
                    &mut value,
                    &[
                        ("{{seq}}", n as u64),
                        ("{{cycle}}", (n / values.len()) as u64),
                        ("{{run}}", run),
                        ("{{elapsed_ms}}", elapsed.as_millis() as u64),
                    ],
                );
                value
            }
        }
    }
}

fn render(value: &mut Value, vars: &[(&str, u64)]) {
    match value {
        Value::Object(map) => map.values_mut().for_each(|v| render(v, vars)),
        Value::Array(items) => items.iter_mut().for_each(|v| render(v, vars)),
        Value::String(s) => {
            for &(token, number) in vars {
                if s == token {
                    *value = number.into();
                    return;
                }
                if s.contains(token) {
                    *s = s.replace(token, &number.to_string());
                }
            }
        }
        _ => {}
    }
}

// Five orders produce six records. The declined order and its retry share a Kafka key.
fn payment(n: usize, run: u64) -> Value {
    let slot = n % 6;
    let order = (n / 6) * 5 + slot.saturating_sub(1);
    json!({
        "order_id": format!("order-{run}-{order}"),
        "email": format!("customer-{}@example.test", order % 100),
        "amount_cents": 500 + (order % 49500 * 7919) % 49500,
        "currency": "EUR",
        "attempt": if slot == 1 { 2 } else { 1 },
        "status": if slot == 0 { "DECLINED" } else { "APPROVED" },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_fifth_order_retries_with_only_attempt_and_status_changed() {
        for first in [0, 6, 12] {
            let mut declined = payment(first, 123);
            assert_eq!(declined["status"], "DECLINED");
            assert_eq!(declined["attempt"], 1);
            declined["attempt"] = json!(2);
            declined["status"] = json!("APPROVED");
            assert_eq!(declined, payment(first + 1, 123));
            for n in first + 2..first + 6 {
                let next = payment(n, 123);
                assert_eq!(next["status"], "APPROVED");
                assert_eq!(next["attempt"], 1);
                assert_ne!(next["order_id"], payment(n - 1, 123)["order_id"]);
            }
        }
    }

    #[test]
    fn replay_checks_the_topic_key_and_clock() -> Result<()> {
        let scenario = Scenario::parse(include_str!("../scenarios/traffic.json"))?;
        let row = r#"{"topic":"store.events","key":"a","at_ms":12,"value":{"session":"a"}}"#;
        assert_eq!(Event::read(row, &scenario, 12)?.at_ms, 12);
        assert!(Event::read(row, &scenario, 13).is_err());
        assert!(Event::read(&row.replace("store.events", "another.topic"), &scenario, 0).is_err());
        assert!(
            Event::read(
                &row.replace(r#""session":"a""#, r#""session":"b""#),
                &scenario,
                0
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn custom_avro_checks_every_template_before_publishing() -> Result<()> {
        let input = include_str!("../scenarios/stock.json");
        let scenario = Scenario::parse(input)?;
        let value = scenario.value(3, 0, Duration::ZERO);
        assert_eq!(value, json!({"sku":"sku-1", "delta":-1, "sequence":3}));
        assert!(Scenario::parse(&input.replace("-1,", "false,")).is_err());
        assert!(Scenario::parse(&input.replace(r#""key": "sku""#, r#""key": "missing""#)).is_err());
        Ok(())
    }

    #[test]
    fn templates_preserve_types_and_correlate_events() -> Result<()> {
        let s = Scenario::parse(include_str!("../scenarios/traffic.json"))?;
        let a = s.value(2, 0, Duration::from_millis(15));
        let b = s.value(3, 0, Duration::from_millis(35));
        assert_eq!(a["elapsed_ms"], 15);
        assert_eq!(b["event"], "checkout");
        assert_eq!(s.key(&a)?, "session-1");
        assert_eq!(s.key(&a)?, s.key(&b)?);
        assert!(s.schema()?.is_none());
        Ok(())
    }
}
