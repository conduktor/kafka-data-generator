#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export DATAGEN_IMAGE="${DATAGEN_IMAGE:-kafka-data-generator:local}"
stack=(docker compose -p "datagen-test-$$" -f compose.yaml)
trap '"${stack[@]}" down -v' EXIT
trap '"${stack[@]}" logs --tail 30 generator' ERR

docker run --rm --pull never "$DATAGEN_IMAGE" preview |
  jq -se 'length == 120 and .[0].key == .[1].key and .[119].at_ms == 60000'

"${stack[@]}" up --no-build --wait --wait-timeout 90 -d generator
# Decode with the broker's independent client to catch framing or schema mistakes.
broker=("${stack[@]}" exec -T redpanda)
# Wait until the producer has created its topics and registered its schema.
"${broker[@]}" curl -fs --retry 20 --retry-delay 1 --retry-all-errors \
  http://localhost:8081/subjects/payments.transactions-value/versions | jq -e '. == [1]'
timeout 30 "${broker[@]}" rpk topic consume payments.transactions --use-schema-registry=value -o start -n 12 -f '%v\n' |
  jq -se 'group_by(.order_id) | any(map(.status) == ["DECLINED", "APPROVED"] and .[0].email == .[1].email)'

"${stack[@]}" restart generator
for topic in orders.created payments.transactions shipments.dispatched; do
  timeout 30 "${broker[@]}" rpk topic consume "$topic" -o end -n 1 -f '%k\n' | grep -E '^order-[0-9]+-[0-9]+$'
done
"${broker[@]}" curl -fsS http://localhost:8081/subjects/payments.transactions-value/versions | jq -e '. == [1]'

# A second Avro record type must use its own registered schema.
"${stack[@]}" run --rm --no-deps -T -v "$PWD/scenarios/stock.json:/stock.json:ro" generator run /stock.json
timeout 30 "${broker[@]}" rpk topic consume store.stock --use-schema-registry=value -o :end -f '%v\n' |
  jq -se 'length == 6 and (map(.delta) | add) == 27 and (map(.sequence) | sort) == [0,1,2,3,4,5]'

# Replay an edited trace. Regenerating the scenario instead would lose the adjustment.
generator=("${stack[@]}" run --rm --no-deps -T generator)
"${generator[@]}" preview stock | jq -c '.value.delta = 42' | "${generator[@]}" replay stock
timeout 30 "${broker[@]}" rpk topic consume store.stock --use-schema-registry=value -o :end -f '%v\n' |
  jq -se 'length == 12 and (map(select(.delta == 42) | .sequence) | sort) == [0,1,2,3,4,5]'

# A finite JSON scenario must produce exactly the previewed events without a registry.
traffic=("${stack[@]}" run --rm --no-deps -T -e KAFKA_SCHEMA_REGISTRY_URL= -v "$PWD/scenarios/traffic.json:/traffic.json:ro" generator)
expected=$("${traffic[@]}" preview /traffic.json | jq -sc 'map(.value) | sort_by(.elapsed_ms)')
"${traffic[@]}" run /traffic.json | jq -e '.acknowledged == 488 and .elapsed_ms >= 20000'
timeout 30 "${broker[@]}" rpk topic consume store.events -o :end -f '%v\n' |
  jq -se --argjson expected "$expected" 'sort_by(.elapsed_ms) == $expected'

# A bounded run must stop at its count, even when that crosses a profile boundary.
"${generator[@]}" run stock --count 7 | jq -e '.acknowledged == 7 and .topic == "store.stock"'
timeout 30 "${broker[@]}" rpk topic consume store.stock -o :end -f '%k\n' | wc -l | grep -Ex '[[:space:]]*19'

# Offline run ID 0 distinguishes replayed records from the continuous demo.
trace=$(docker run --rm --pull never "$DATAGEN_IMAGE" preview checkout | jq -sc '.[0:16]')
jq -c '.[]' <<<"$trace" | "${generator[@]}" replay checkout |
  jq -e '.acknowledged == 16 and .topics == {"orders.created":5,"payments.transactions":6,"shipments.dispatched":5}'

# A separate client checks Kafka keys and all values in each topic, including Avro.
for topic in orders.created payments.transactions shipments.dispatched; do
  flags=()
  if [[ "$topic" == payments.transactions ]]; then flags+=(--use-schema-registry=value); fi
  timeout 30 "${broker[@]}" rpk topic consume "$topic" "${flags[@]}" -o :end -f '%k\t%v\n' |
    jq -Rse --arg topic "$topic" --argjson trace "$trace" '
      def ordered: sort_by(.key, .value.attempt);
      [split("\n")[] | select(startswith("order-0-")) | split("\t") | {key:.[0],value:(.[1]|fromjson)}] | ordered ==
      ([$trace[] | select(.topic == $topic) | {key,value}] | ordered)'
done

# Neither the generator nor the independent readers above should create a consumer group.
"${broker[@]}" rpk group list --format json | jq -e 'length == 0'
