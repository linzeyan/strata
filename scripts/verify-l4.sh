#!/usr/bin/env bash
# L4 acceptance check (docs/roadmap.md, L4). Needs Docker.
# Every step logs to target/verify-l4/<step>.log; a step/status summary is printed at the end.
set -u
LAYER=l4
EXPECTED_STEPS=7
source "$(dirname "$0")/lib.sh"

FLUSH=(STRATA_FLUSH_ROWS=500 STRATA_FLUSH_INTERVAL_MS=100)
# Compaction waits for the restart: the checks before it need the deletion vectors they make, and
# the restart checks what compaction does with them.

steps() {
  run 01-cluster cluster_up || return
  run 02-build build || return
  start_aggregator 03-aggregator "${FLUSH[@]}" || return
  run 04-checks "$VERIFY" l4-checks "$OUT/03-aggregator.log"
  stop_aggregator
  start_aggregator 05-aggregator-restart "${FLUSH[@]}" STRATA_COMPACT_INTERVAL_MS=200 \
    STRATA_GC_GRACE_MS=2000 || return
  run 06-restart "$VERIFY" l4-restart "$OUT/05-aggregator-restart.log"
  stop_aggregator
  run 07-no-warnings no_warnings
}

steps
summary
