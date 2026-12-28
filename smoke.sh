#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export DATAGEN_IMAGE="${DATAGEN_IMAGE:-kafka-data-generator:local}"
stack=(docker compose -p "datagen-test-$$" -f compose.yaml)
trap '"${stack[@]}" down -v' EXIT
trap '"${stack[@]}" logs --tail 30 payments' ERR

docker run --rm --pull never "$DATAGEN_IMAGE" preview |
  jq -se 'length == 120 and .[0].key == .[1].key and .[119].at_ms == 60000'

"${stack[@]}" up --no-build --wait --wait-timeout 90 -d payments
# Decode with the broker's independent client to catch framing or schema mistakes.
broker=("${stack[@]}" exec -T redpanda)
timeout 30 "${broker[@]}" rpk topic consume payments.transactions --use-schema-registry=value -o start -n 12 -f '%v\n' |
  jq -se 'group_by(.order_id) | any(map(.status) == ["DECLINED", "APPROVED"] and .[0].email == .[1].email)'

"${stack[@]}" restart payments
"${stack[@]}" exec -T payments /datagen check
"${broker[@]}" curl -fsS http://localhost:8081/subjects/payments.transactions-value/versions | jq -e '. == [1]'

# A second Avro record type must use its own registered schema.
"${stack[@]}" run --rm --no-deps -T -v "$PWD/scenarios/stock.json:/stock.json:ro" payments run /stock.json
timeout 30 "${broker[@]}" rpk topic consume store.stock --use-schema-registry=value -o :end -f '%v\n' |
  jq -se 'length == 6 and (map(.delta) | add) == 27 and (map(.sequence) | sort) == [0,1,2,3,4,5]'

# Replay an edited trace. Regenerating the scenario instead would lose the adjustment.
stock=("${stack[@]}" run --rm --no-deps -T payments)
"${stock[@]}" preview stock | jq -c '.value.delta = 42' | "${stock[@]}" replay stock
timeout 30 "${broker[@]}" rpk topic consume store.stock --use-schema-registry=value -o :end -f '%v\n' |
  jq -se 'length == 12 and (map(select(.delta == 42) | .sequence) | sort) == [0,1,2,3,4,5]'

# A finite JSON scenario must produce exactly the previewed events without a registry.
traffic=("${stack[@]}" run --rm --no-deps -T -e KAFKA_SCHEMA_REGISTRY_URL= -v "$PWD/scenarios/traffic.json:/traffic.json:ro" payments)
expected=$("${traffic[@]}" preview /traffic.json | jq -sc 'map(.value) | sort_by(.elapsed_ms)')
"${traffic[@]}" run /traffic.json | jq -e '.acknowledged == 488 and .elapsed_ms >= 20000'
timeout 30 "${broker[@]}" rpk topic consume store.events -o :end -f '%v\n' |
  jq -se --argjson expected "$expected" 'sort_by(.elapsed_ms) == $expected'

# A bounded run must stop at its count, even when that crosses a profile boundary.
"${stock[@]}" run stock --count 7 | jq -e '.acknowledged == 7 and .topic == "store.stock"'
timeout 30 "${stock[@]}" consume stock --count 3 | jq -se 'length == 3'
