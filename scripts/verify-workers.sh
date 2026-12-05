#!/usr/bin/env bash
# T16 (docs/testing.md): leaf workers read the segments (design.md D50). Needs a cluster
# (STRATA_CLUSTER, scripts/lib.sh). Every step logs to <out>/<step>.log; a step/status summary is
# printed at the end.
set -u
LAYER=workers
EXPECTED_STEPS=16
source "$(dirname "$0")/lib.sh"

steps() {
  run 01-cluster cluster_up || return
  run 02-build build || return
  # A threshold of one flushes every columnstore row, so the checks read segments only.
  start_aggregator 03-aggregator STRATA_FLUSH_ROWS=1 STRATA_FLUSH_INTERVAL_MS=100 || return
  run 04-checks "$VERIFY" workers-checks "$OUT/03-aggregator.log" "$OUT"
  run 05-stop-worker stop_worker 1
  run 06-down "$VERIFY" workers-down "$OUT/03-aggregator.log"
  run 07-start-worker start_worker 1
  run 08-up "$VERIFY" workers-up "$OUT/03-aggregator.log"
  # Stopped, not killed: its connection stays open, and only the answer never comes.
  run 09-pause-worker kill -STOP "${WORKER_PIDS[1]}"
  run 10-hung "$VERIFY" workers-hung "$OUT/03-aggregator.log"
  run 11-resume-worker kill -CONT "${WORKER_PIDS[1]}"
  run 12-up-again "$VERIFY" workers-up "$OUT/03-aggregator.log"
  stop_aggregator
  # Empty: no workers, and the aggregator reads the segments itself.
  start_aggregator 13-aggregator-local STRATA_WORKERS= || return
  run 14-local "$VERIFY" workers-local "$OUT/13-aggregator-local.log"
  stop_aggregator
  expect_refusal 15-refuse-worker-count 'STRATA_WORKERS lists 1 workers, STRATA_LEAVES 2' \
    STRATA_WORKERS=127.0.0.1:5451
  # The ones 06 and 10 expect.
  run 16-no-warnings no_warnings 'worker unreachable'
}

steps
summary
