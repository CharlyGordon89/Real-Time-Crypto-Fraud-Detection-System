#!/usr/bin/env bash
set -euo pipefail
rpk topic create trades.raw trades.labeled sec.events || true
echo "Topics ensured: trades.raw, trades.labeled, sec.events"
