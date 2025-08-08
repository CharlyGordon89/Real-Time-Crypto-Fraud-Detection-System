#!/usr/bin/env bash
set -e
rpk topic create trades.raw trades.labeled sec.events || true
