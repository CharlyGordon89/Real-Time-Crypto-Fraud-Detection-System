#!/usr/bin/env bash
set -euo pipefail
curl -s -XDELETE localhost:8474/proxies/kafka_proxy/toxics | jq .
