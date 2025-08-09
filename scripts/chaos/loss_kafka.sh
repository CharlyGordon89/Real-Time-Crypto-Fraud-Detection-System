#!/usr/bin/env bash
set -euo pipefail
LOSS="${1:-5}"  # percent

curl -s -XPOST localhost:8474/proxies/kafka_proxy/toxics -d "{
  \"name\": \"kafka_loss\",
  \"type\": \"limit_data\",
  \"stream\": \"downstream\",
  \"attributes\": {\"rate\": 1024}
}" | jq .

# Note: Toxiproxy doesn’t have a pure 'loss' toxic; using rate limit to simulate pressure.
