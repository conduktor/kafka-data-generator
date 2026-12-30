# Kafka Data Generator

Build reproducible Kafka benchmarks from rate profiles. Stream correlated JSON, Avro or Protobuf records across topics, mix small and large binary or text values, then replay the same traffic against different consumers.

[Open the playground](https://www.conduktor.io/tools/kafka-data-generator#playground) to shape traffic and see how keys spread across partitions.

![Constant rate, linear ramp, staircase, periodic bursts, sine wave, exponential ramp, Gaussian peak and seeded arrivals.](assets/profiles.svg)

The [benchmark scenario](scenarios/benchmark.json) schedules **8,137 records over 75 seconds**. It steps from 100 to 400 records/s to find a saturation point, pauses for five seconds to measure lag recovery, then sends 250 ms bursts every two seconds.

```sh
kafka-data-generator plan benchmark              # Validate offline
kafka-data-generator preview benchmark > bench.jsonl
```

These are open workloads. The schedule sets the target rate independently of consumer throughput. Add a `seed` to any rate profile to randomize arrival times while keeping the record count fixed. Reusing the seed reproduces the same timing.

[Linux binaries](https://github.com/conduktor/kafka-data-generator/releases) · [Docker image](https://hub.docker.com/r/conduktor/kafka-data-generator) · [CI](https://github.com/conduktor/kafka-data-generator/actions/workflows/ci.yml) · [Apache 2.0](LICENSE)

## Compose a traffic spike

![Target produce rate over 20 seconds. A linear ramp reaches 10 records/s, a Gaussian peak reaches 100 records/s at 10 seconds, then the rate falls to zero.](assets/traffic.svg)

[**488 records**](scenarios/traffic.json) · **20 seconds** · **244 distinct keys** · **100 records/s peak**

```json
[
  { "shape": "linear", "seconds": 5, "from": 0, "to": 10 },
  { "shape": "bell", "seconds": 10, "base": 10, "peak": 100, "sigma": 1.5 },
  { "shape": "linear", "seconds": 5, "from": 10, "to": 0 }
]
```

These are the three stages of the built-in `traffic` scenario. Increase `sigma` to widen the peak. Use `example benchmark` to get editable JSON for all profiles, including a `pause` stage.

## Reproduce a benchmark

Save a trace once. Replay it against two versions of a consumer and compare peak lag and recovery time. Each line specifies a relative send time in milliseconds, a topic, a Kafka key and a value.

```sh
kafka-data-generator preview traffic > spike.jsonl
kafka-data-generator replay traffic < spike.jsonl
```

`preview` runs offline. `replay` uses [your Kafka connection](#connect-to-kafka) and reads the trace in order. Edit the payloads or timestamps to reproduce a failure. Keep `at_ms` nondecreasing and the key consistent with the payload. Earlier records may already be in Kafka if a later line fails validation.

To generate a fresh workload, edit the [scenario](scenarios/traffic.json) and run it directly.

```sh
kafka-data-generator example traffic > workload.json
kafka-data-generator plan workload.json
kafka-data-generator run workload.json
```

## Control key skew and record size

The [distribution scenario](scenarios/distribution.json) targets 1,000 records/s across 1,000 customer keys. A Zipf exponent of 1.1 sends about 18% of the records to the first customer. Change the key to `merchant_id` to give one merchant 80% of the traffic.

```sh
kafka-data-generator example distribution |
  jq '.key = "merchant_id" | .pad_to_bytes = 2048' > skew.json
kafka-data-generator run skew.json
```

`pad_to_bytes` adds a `padding` field to reach the exact serialized JSON value size. A `bytes` variable sets the size of just one ASCII field. Both exclude Kafka keys and headers. Keep `source.seed` fixed to reproduce the same values. A stage's `seed` controls arrival times independently.

### Mix small and large messages

The [sizes scenario](scenarios/sizes.json) sends 500 records/s. It draws each binary value's size from a weighted mix of 500 bytes (90%), 5,000 bytes (9%) and 100,000 bytes (1%). The seed makes the draws reproducible. To try the examples from a checkout, run `cargo install --locked --path .` at the repository root.

```sh
kafka-data-generator plan sizes --sample 1000
kafka-data-generator run sizes

# Same keys and rate, 1,000 bytes of printable text per record
kafka-data-generator example sizes |
  jq '.encoding = {"type":"text","size":1000}' | kafka-data-generator run -
```

`encoding.size`, `pad_to_bytes` and the `bytes` variable accept a byte count (1 to 1,048,576) or a list of `{"bytes":500,"weight":90}` entries with positive integer weights. Check your broker and producer limits for large records.

For a UTF-8 template, use `"encoding":{"type":"text"}` and `"value":"online {{source.device}}"` at the output level. Text and binary outputs take their Kafka key from the source. JSONL traces encode binary values in Base64. Replay restores the original bytes.

### Read the results

`plan --sample N` measures the first N records offline, stopping at the end of one cycle. It also breaks down sizes by topic. Offline runs use 0 for `{{run}}`, so a live run ID can change the length of a template.

`run` and `replay` report serialized sizes in `value_bytes` and throughput in decimal MB/s (`mb_per_sec`) before compression. Keys and headers are excluded. Tombstones count as zero bytes. Above 4,096 distinct sizes, `percentiles_approximate` flags the p50, p95 and p99 estimates.

Compare `target_records_per_sec` with `records_per_sec` and `max_send_delay_ms` to see whether the producer kept up. `ack_ms` measures enqueue to delivery callback, including batching and network time. Measure consumer latency separately.

## Generate from a schema

```sh
kafka-data-generator from-schema json-schema order.json --seed 42 --count 100
kafka-data-generator from-schema avro order.avsc --sizes --count 1000
kafka-data-generator from-schema avro order.avsc --scenario orders --key id > orders.json
kafka-data-generator preview orders.json | head -n 3

protoc --include_imports --descriptor_set_out=orders.pb orders.proto
kafka-data-generator from-schema protobuf orders.pb --message shop.Order \
  --scenario orders.raw --key orderId > orders-raw.json
```

`from-schema` writes JSONL by default. Use `--sizes` to estimate the size distribution offline. The default is 100 samples. Set `--count` to change it. The CLI serializes each sample with your schema. Avro values include the five-byte Registry prefix.

Use `--scenario` to embed the schema and generate a new sample at each deadline. Choose a required, nonempty string or numeric key. Use the Protobuf JSON field name, such as `orderId` for `order_id`.

Avro uses Schema Registry. Protobuf writes raw message bytes. JSON Schema supports objects, arrays, enums, bounds, local references, UUIDs and date-times. Recursive types, remote references and unsupported constraints such as `pattern` fail offline.

## Correlate records across Kafka topics

The [lifecycle scenario](scenarios/lifecycle.json) schedules four new orders per second. A payment occurs 100 ms after creation, then takes 600 ms to arrive. The shipment occurs 300 ms after creation, so its record arrives first. Both copies of the payment keep the same order ID, customer ID and event time.

```sh
kafka-data-generator preview lifecycle | jq -c 'select(.key == "order-0")'
```

For a `lifecycle` source, stage rates count new entities per second. Each step advances event time by `after_ms`. Set `delay_ms` to delay delivery or `duplicates` to add copies. Every step for an entity shares its `{{entity}}` and seeded variables. The next cycle starts after the last delayed step.

The [checkout scenario](scenarios/checkout.json) publishes 75 orders, 90 payment attempts and 75 shipments per minute. Each order keeps its Kafka key across all three topics. One order in five needs a payment retry. Only the successful attempt triggers a shipment.

```sh
kafka-data-generator plan checkout
kafka-data-generator preview checkout | head -n 4
```

The first four JSONL records describe one order. Times are relative to the start of the run.

```text
 250 ms   orders.created         order-0-0   JSON   amount_cents=500
 500 ms   payments.transactions  order-0-0   Avro   DECLINED   attempt 1
 750 ms   payments.transactions  order-0-0   Avro   APPROVED   attempt 2
1000 ms   shipments.dispatched   order-0-0   JSON   shipment-order-0-0
```

For a custom scenario, start with `example checkout`. One source row feeds an ordered list of `outputs`. Each output picks its own topic, key field and encoding. Omit `value` to send the full row, or project fields with `{{source.field}}`. A full-field reference preserves its JSON type.

For example, this output routes only approved payments to a shipment topic.

```json
{
  "topic": "shipments.dispatched",
  "key": "order_id",
  "encoding": { "type": "json" },
  "when": { "status": "APPROVED" },
  "value": {
    "order_id": "{{source.order_id}}",
    "shipment_id": "shipment-{{source.order_id}}",
    "payment_attempt": "{{source.attempt}}"
  }
}
```

Use `when` for equality on literal fields in [template rows](scenarios/stock.json), or on `attempt` and `status` in [payments](scenarios/payments.json). This lets `plan` count records per topic offline. Rates and limits count records across all topics. A count can stop mid-order. Kafka guarantees ordering within a partition only. Use the key to correlate records across topics.

For a compacted topic, set `compact` to `true` and add a rule such as `"tombstone_when": {"retired": true}`. Matching rows keep their key and send a Kafka null. Existing topics keep their broker settings.

For schema evolution tests, add an array of Avro writer schemas in `encoding.revisions`. The producer rotates through the original schema and each revision in order. Use `plan` to check every template against every schema offline.

## Automate with a CLI or an agent

```sh
kafka-data-generator describe                    # JSON command and capability discovery
kafka-data-generator plan traffic               # Local validation, no network calls
kafka-data-generator generate 10000 stock > fixtures.jsonl
```

```json
{"duration_ms":20000,"encoding":"json","key":"session","records":488,"topic":"store.events"}
```

`plan traffic` returns the object above. Pass `-` as the scenario to read JSON from stdin. Use `generate` for raw values without delays and `preview` for replayable traces.

- `run` sends one cycle. Use `--count N` for an exact count or `--repeat` for continuous traffic. `run` and `replay` write to Kafka without reading topics, joining a consumer group or committing offsets.
- stdout carries JSON or JSONL. Diagnostics go to stderr. Check the exit status before using output. A failed run can leave a partial result.

## Connect to Kafka

Set `KAFKA_BOOTSTRAP_SERVERS` to a comma-separated list of `host:port` pairs. By default the CLI uses PLAINTEXT and expects an existing topic. Set `KAFKA_TOPIC_MODE=create` to request the broker's partition and replication defaults.

For [Confluent Cloud](https://docs.confluent.io/cloud/current/cp-component/clients-cloud-config.html) with API keys, load credentials from your secret store. Kafka and Schema Registry use separate keys.

```sh
export KAFKA_BOOTSTRAP_SERVERS="$KAFKA_ENDPOINT"
export KAFKA_SECURITY_PROTOCOL=SASL_SSL KAFKA_SASL_MECHANISM=PLAIN
export KAFKA_SASL_USERNAME="$KAFKA_API_KEY" KAFKA_SASL_PASSWORD="$KAFKA_API_SECRET"
# Avro only
export KAFKA_SCHEMA_REGISTRY_URL="$SR_ENDPOINT"
export KAFKA_SCHEMA_REGISTRY_USERNAME="$SR_API_KEY" KAFKA_SCHEMA_REGISTRY_PASSWORD="$SR_API_SECRET"
```

Avro registers the value schema under `<topic>-value`. Set `KAFKA_AUTO_REGISTER_SCHEMAS=false` to require a matching registered schema.

<details>
<summary>TLS, mTLS and SCRAM for Apache Kafka, Redpanda and Confluent Platform</summary>

Use `SSL` for TLS or `SASL_SSL` with `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`. For private CAs, set `KAFKA_SSL_CA_LOCATION` and `KAFKA_SCHEMA_REGISTRY_SSL_CA_LOCATION` to the respective PEM files. For broker mTLS, set `KAFKA_SSL_CERTIFICATE_LOCATION` and `KAFKA_SSL_KEY_LOCATION`, plus `KAFKA_SSL_KEY_PASSWORD` for an encrypted key. Registry Basic auth requires HTTPS.

</details>

## Run locally with Docker

Preview the first order offline.

```sh
docker run --rm conduktor/kafka-data-generator:0.6.0 preview checkout | head -n 4
```

To run the same scenario against a local broker, start the bundled Compose stack.

```sh
git clone https://github.com/conduktor/kafka-data-generator.git
cd kafka-data-generator
docker compose up -d --wait
```

Compose starts Redpanda with Schema Registry and one producer running `checkout` continuously. The local `demo` topic mode uses three partitions, one replica and bounded retention. Run `docker compose down -v` to stop the demo and delete its local data.

## Contribute

Small, reproducible scenarios are welcome. Include synthetic data and the behavior you're testing. Run `cargo test --locked` with Rust, CMake and OpenSSL 3 development files. Run `docker build -t kafka-data-generator:local .` and `./smoke.sh` for broker tests with Docker Compose, jq and GNU timeout.

[Conduktor](https://www.conduktor.io/get-started) · [Apache License 2.0](LICENSE)
