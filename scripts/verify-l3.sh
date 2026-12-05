#!/usr/bin/env bash
# L3 acceptance check (docs/roadmap.md, L3). Needs Docker.
# Every step logs to target/verify-l3/<step>.log; a step/status summary is printed at the end.
set -u
LAYER=l3
EXPECTED_STEPS=7
source "$(dirname "$0")/lib.sh"

FLUSH=(STRATA_FLUSH_ROWS=500 STRATA_FLUSH_INTERVAL_MS=100)

steps() {
  run 01-cluster cluster_up || return
  run 02-build build || return
  start_aggregator 03-aggregator "${FLUSH[@]}" || return
  run 04-checks "$VERIFY" l3-checks "$OUT/03-aggregator.log"
  stop_aggregator
  start_aggregator 05-aggregator-restart "${FLUSH[@]}" || return
  run 06-restart "$VERIFY" l3-restart "$OUT/05-aggregator-restart.log"
  stop_aggregator
  run 07-no-warnings no_warnings
}

steps
summary
