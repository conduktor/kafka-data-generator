# Kafka Data Generator

[![Test and release](https://github.com/conduktor/kafka-data-generator/actions/workflows/ci.yml/badge.svg)](https://github.com/conduktor/kafka-data-generator/actions/workflows/ci.yml)
[Docker Hub](https://hub.docker.com/r/conduktor/kafka-data-generator) · [Linux binaries](https://github.com/conduktor/kafka-data-generator/releases) · [Apache 2.0](LICENSE)

A card payment fails. Half a second later, the retry goes through. Does your dashboard count one order or two?

Generate synthetic test data as JSON Lines on your laptop, or send JSON and Avro events to Kafka. This small Rust CLI can replay the same traffic every time you change your consumer.

## Two attempts, one order

Try it with Docker. You don't need a Kafka cluster.

```sh
docker run --rm conduktor/kafka-data-generator:0.1.0 generate 2
```

| order_id | attempt | amount_cents | status |
| --- | ---: | ---: | --- |
| order-0-0 | 1 | 500 | DECLINED |
| order-0-0 | 2 | 500 | APPROVED |

Both events carry the same customer email and order ID. On Kafka, the order ID is also the key, so both attempts land on the same partition.

Need a fixture for a test? Change `2` to `10000` and redirect stdout to a file. You get one JSON object per line, immediately and in the same order on every run.

## Replay a flash sale

![Traffic ramps from 0 to 10 events per second, peaks at 100 after 10 seconds, then falls to zero at 20 seconds.](assets/traffic.svg)

How long does your consumer take to catch up after the spike? Start a local Redpanda broker with Schema Registry and a stream of payments, then replay 244 shopping sessions on `store.events`.

```sh
git clone https://github.com/conduktor/kafka-data-generator.git
cd kafka-data-generator
docker compose up -d --wait

docker run --rm conduktor/kafka-data-generator:0.1.0 preview traffic > rush.jsonl
docker compose run --rm --no-deps -T payments replay traffic < rush.jsonl
```

Keep `rush.jsonl` with your test. Each line holds a send time in milliseconds from the start, a topic, a key and a value. Run the last command again after a code change. Or edit the trace to reproduce a particular failure.

`replay` reads the trace as it goes. Keep times in ascending order and keys consistent with the payload. If a line fails validation, earlier records may already be in Kafka.

## Design your own traffic

Start with the scenario closest to your test.

| Scenario | Kafka format | What to try |
| --- | --- | --- |
| [payments](scenarios/payments.json) | Avro | Two attempts per second. Every fifth order needs a retry. Check your revenue calculation. |
| [traffic](scenarios/traffic.json) | JSON | Pair a product view with a checkout. Change the height or width of the Gaussian spike and watch consumer lag. |
| [stock](scenarios/stock.json) | Avro | Add 10 units, sell one, then switch SKUs. Check the balance for each product. |

Export a scenario, edit its payloads or rates, then inspect the schedule offline.

```sh
docker run --rm conduktor/kafka-data-generator:0.1.0 example traffic > sale.json
docker run --rm -i conduktor/kafka-data-generator:0.1.0 preview - < sale.json
```

Combine constant rates, linear ramps and bell curves. To link events, put `"session-{{cycle}}"` in both the view and checkout templates. They share an ID until the list starts over. Use `{{seq}}` for a unique number per event.

Want one ID to follow an order across orders, payments and shipments? Each scenario currently writes to one topic. [Share the sequence you'd like to model](https://github.com/conduktor/kafka-data-generator/issues/new).

## Send it to Kafka

With the local stack running, stream your edited scenario, inspect payments, then shut down the demo.

```sh
docker compose run --rm --no-deps -T payments run - < sale.json
docker compose run --rm --no-deps payments consume
# Press Ctrl+C to stop reading.
docker compose down -v
```

For your own test cluster, set `KAFKA_BOOTSTRAP_SERVERS` (PLAINTEXT). For Avro, add `KAFKA_SCHEMA_REGISTRY_URL` (HTTP). The generator creates missing topics and registers Avro value schemas. Run `--help` for all commands.

## Contribute

Have a small scenario that caught a real bug? Open a pull request with synthetic data and tell us what to look for. Run `cargo test --locked` with Rust and CMake installed. For the Kafka tests, run `docker build -t kafka-data-generator:local .` and `./smoke.sh` with Docker Compose, jq and GNU timeout.

Built by [Conduktor](https://www.conduktor.io/get-started) · [Apache License 2.0](LICENSE)
