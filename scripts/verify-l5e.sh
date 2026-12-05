#!/usr/bin/env bash
# L5e acceptance check (docs/roadmap.md, L5e): aggregation pushdown. Needs Docker.
# Every step logs to target/verify-l5e/<step>.log; a step/status summary is printed at the end.
set -u
LAYER=l5e
EXPECTED_STEPS=5
source "$(dirname "$0")/lib.sh"

steps() {
  run 01-cluster cluster_up || return
  run 02-build build || return
  start_aggregator 03-aggregator STRATA_FLUSH_ROWS=500 STRATA_FLUSH_INTERVAL_MS=100 || return
  run 04-checks "$VERIFY" l5e-checks "$OUT/03-aggregator.log"
  stop_aggregator
  run 05-no-warnings no_warnings
}

steps
summary
