#!/usr/bin/env bash
set -euo pipefail
DELAY_MS="${1:-200}"
JITTER_MS="${2:-50}"

curl -s -XPOST localhost:8474/proxies/kafka_proxy/toxics -d "{
  \"name\": \"kafka_latency\",
  \"type\": \"latency\",
  \"stream\": \"downstream\",
  \"attributes\": {\"latency\": ${DELAY_MS}, \"jitter\": ${JITTER_MS}}
}" | jq .
