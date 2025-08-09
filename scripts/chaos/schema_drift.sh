#!/usr/bin/env bash
set -euo pipefail
docker compose exec -T postgres psql -U fraud -d fraud -c 'ALTER TABLE trade_features ADD COLUMN IF NOT EXISTS drift_extra_col REAL;'
echo "Added drift_extra_col to trade_features."
