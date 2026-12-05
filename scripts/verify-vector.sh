#!/usr/bin/env bash
# T15 (docs/testing.md): pgvector's vector against Postgres with pgvector on the meta node. Needs a
# cluster (STRATA_CLUSTER, scripts/lib.sh) whose nodes have pgvector. Every step logs to
# <out>/<step>.log; a step/status summary is printed at the end.
set -u
LAYER=vector
EXPECTED_STEPS=5
source "$(dirname "$0")/lib.sh"

steps() {
  run 01-cluster cluster_up || return
  run 02-build build || return
  # A threshold of one flushes every columnstore row, so its checks read segments only. Compaction
  # every second rewrites segments with deleted rows, and builds graphs for a new index (D49).
  start_aggregator 03-aggregator STRATA_FLUSH_ROWS=1 STRATA_FLUSH_INTERVAL_MS=100 \
    STRATA_COMPACT_INTERVAL_MS=1000 || return
  run 04-checks "$VERIFY" vector-checks
  stop_aggregator
  run 05-no-warnings no_warnings
}

steps
summary
