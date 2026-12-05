#!/usr/bin/env bash
# T4 (docs/testing.md): SQL edges, refusals, atomic failing writes, transaction blocks, the
# protocol, and queries compared with plain Postgres. Needs a cluster (STRATA_CLUSTER,
# scripts/lib.sh). Every step logs to <out>/<step>.log; a step/status summary is printed at the end.
set -u
LAYER=sql
EXPECTED_STEPS=5
source "$(dirname "$0")/lib.sh"

steps() {
  run 01-cluster cluster_up || return
  run 02-build build || return
  # A threshold of one flushes every columnstore row, so those tables are read from segments.
  start_aggregator 03-aggregator STRATA_FLUSH_ROWS=1 STRATA_FLUSH_INTERVAL_MS=100 || return
  run 04-checks "$VERIFY" sql-checks "$OUT/03-aggregator.log" "$BIN"
  stop_aggregator
  run 05-no-warnings no_warnings
}

steps
summary
