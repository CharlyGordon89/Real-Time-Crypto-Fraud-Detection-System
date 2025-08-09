#!/usr/bin/env bash
set -euo pipefail

# Kafka proxy on 8666 -> redpanda:9092
curl -s -XPOST localhost:8474/proxies -d '{
  "name": "kafka_proxy",
  "listen": "0.0.0.0:8666",
  "upstream": "redpanda:9092",
  "enabled": true
}' || true

# Postgres proxy on 8667 -> postgres:5432
curl -s -XPOST localhost:8474/proxies -d '{
  "name": "pg_proxy",
  "listen": "0.0.0.0:8667",
  "upstream": "postgres:5432",
  "enabled": true
}' || true

echo "Proxies ready."
