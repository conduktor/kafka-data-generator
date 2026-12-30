#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export DATAGEN_IMAGE="${DATAGEN_IMAGE:-kafka-data-generator:local}"
stack=(docker compose -p "datagen-test-$$" -f compose.yaml)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"; "${stack[@]}" down -v' EXIT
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

# Delivery metrics count encoded value bytes. Verify them independently on the broker.
jq '.pad_to_bytes = 1536' scenarios/distribution.json |
  "${generator[@]}" run - --count 500 |
  jq -e '.acknowledged == 500 and .target_records_per_sec == 1000 and
    .records_per_sec > 0 and .mb_per_sec > 0 and .bytes_sent == 768000 and
    .value_bytes.mean == 1536 and .value_bytes.p99 == 1536 and
    .ack_ms.p50 > 0 and .ack_ms.p50 <= .ack_ms.p95 and .ack_ms.p95 <= .ack_ms.p99'
timeout 30 "${broker[@]}" rpk topic consume orders.benchmark -o :end |
  jq -se 'length == 500 and all(.[]; (.value | utf8bytelength) == 1536 and (.value | fromjson | .payload | length) == 1024)'

# The schema drives values across cycles and the broker decodes the real Avro wire format.
sizes=$(jq '.encoding.schema' scenarios/stock.json |
  "${generator[@]}" from-schema avro - --seed 42 --sizes --count 10 | jq '.value_bytes')
jq '.encoding.schema' scenarios/stock.json |
  "${generator[@]}" from-schema avro - --seed 42 --scenario sampled.stock --key sku |
  "${generator[@]}" run - --count 10 | jq -e --argjson sizes "$sizes" '.acknowledged == 10 and .value_bytes == $sizes'
timeout 30 "${broker[@]}" rpk topic consume sampled.stock -o :end -f '%V\n' |
  jq -se --argjson sizes "$sizes" 'add == $sizes.total'
timeout 30 "${broker[@]}" rpk topic consume sampled.stock --use-schema-registry=value -o :end -f '%v\n' |
  jq -se 'length == 10 and (map(.sku) | unique | length) == 10'

# Check late delivery and duplicate events across two topics against the offline trace.
"${generator[@]}" run lifecycle |
  jq -e '.acknowledged == 120 and .topics == {"orders.events":80,"payments.captured":40}'
for topic in orders.events payments.captured; do
  expected=$("${generator[@]}" preview lifecycle | jq -sc --arg t "$topic" 'map(select(.topic == $t) | [.key,.value]) | sort')
  timeout 30 "${broker[@]}" rpk topic consume "$topic" -o :end |
    jq -se --argjson expected "$expected" 'map([.key,(.value|fromjson)]) | sort == $expected'
done

# The trace holds base64, Kafka holds the original bytes. Check both run and replay.
"${generator[@]}" preview sizes > "$scratch/trace"
sizes=$("${generator[@]}" plan sizes --sample 1000 | jq '.value_bytes')
"${generator[@]}" run sizes |
  jq -e --argjson sizes "$sizes" '.acknowledged == 1000 and .value_bytes == $sizes and .bytes_sent == $sizes.total'
"${generator[@]}" replay sizes < "$scratch/trace" |
  jq -e --argjson sizes "$sizes" '.acknowledged == 1000 and .value_bytes == $sizes'
jq -r '[.key, .value] | @tsv' "$scratch/trace" "$scratch/trace" | LC_ALL=C sort > "$scratch/expected"
timeout 30 "${broker[@]}" rpk topic consume payloads.benchmark -o :end -f '%k\t%v{base64}\n' |
  LC_ALL=C sort > "$scratch/actual"
cmp "$scratch/expected" "$scratch/actual"

# UTF-8 strings are written without JSON delimiters. Count bytes even for multibyte text.
jq '.topic="payloads.text" | .encoding={"type":"text"} | .value="café ☕"' scenarios/sizes.json |
  "${generator[@]}" run - --count 20 | jq -e '.value_bytes.total == 180'
timeout 30 "${broker[@]}" rpk topic consume payloads.text -o :end -f '%v\n' |
  jq -Rse 'split("\n") | .[:-1] | length == 20 and all(.[]; . == "café ☕")'

# Neither the generator nor the independent readers above should create a consumer group.
"${broker[@]}" rpk group list --format json | jq -e 'length == 0'
