#!/usr/bin/env bash
# L5d acceptance check (docs/roadmap.md, L5d): streaming scans. Needs Docker.
# Every step logs to target/verify-l5d/<step>.log; a step/status summary is printed at the end.
set -u
LAYER=l5d
EXPECTED_STEPS=5
source "$(dirname "$0")/lib.sh"

steps() {
  run 01-cluster cluster_up || return
  run 02-build build || return
  start_aggregator 03-aggregator STRATA_FLUSH_ROWS=500 STRATA_FLUSH_INTERVAL_MS=100 || return
  # The checks sample the aggregator's memory.
  run 04-checks env STRATA_AGGREGATOR_PID="$AGG_PID" "$VERIFY" l5d-checks "$OUT/03-aggregator.log"
  stop_aggregator
  run 05-no-warnings no_warnings
}

steps
summary
