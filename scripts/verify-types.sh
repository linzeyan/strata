#!/usr/bin/env bash
# T3 (docs/testing.md): every column type through every read and write path. Needs a cluster
# (STRATA_CLUSTER, scripts/lib.sh). Every step logs to <out>/<step>.log; a step/status summary is
# printed at the end.
set -u
LAYER=types
EXPECTED_STEPS=5
source "$(dirname "$0")/lib.sh"

steps() {
  run 01-cluster cluster_up || return
  run 02-build build || return
  # A threshold of one flushes every columnstore row, so filters there run on segments only.
  start_aggregator 03-aggregator STRATA_FLUSH_ROWS=1 STRATA_FLUSH_INTERVAL_MS=100 || return
  run 04-checks "$VERIFY" types-checks "$OUT/03-aggregator.log"
  stop_aggregator
  run 05-no-warnings no_warnings
}

steps
summary
