#!/usr/bin/env bash
# L2 acceptance check (docs/roadmap.md, L2). Needs Docker.
# Every step logs to target/verify-l2/<step>.log; a step/status summary is printed at the end.
set -u
LAYER=l2
EXPECTED_STEPS=11
source "$(dirname "$0")/lib.sh"

# Small thresholds so that 100k rows produce many segments and gc runs within seconds.
FLUSH=(STRATA_FLUSH_ROWS=500 STRATA_FLUSH_INTERVAL_MS=100 STRATA_GC_GRACE_MS=2000)

steps() {
  run 01-cluster cluster_up || return
  run 02-build build || return
  start_aggregator 03-aggregator "${FLUSH[@]}" || return
  run 04-checks "$VERIFY" l2-checks "$OUT/03-aggregator.log"
  stop_aggregator
  # Without STRATA_SEGMENT_CACHE_DIR the cache is on all the same, under the user's cache
  # directory (design.md D24); l2-restart finds it under this HOME. Without workers, so that this
  # aggregator reads the segments, into that cache (D50).
  unset STRATA_SEGMENT_CACHE_DIR XDG_CACHE_HOME
  export HOME=$PWD/$OUT/home
  start_aggregator 05-aggregator-restart "${FLUSH[@]}" STRATA_WORKERS= || return
  run 06-restart "$VERIFY" l2-restart "$OUT/05-aggregator-restart.log"
  stop_aggregator
  # The same HOME again: the cache the aggregator before kept (D24).
  start_aggregator 07-aggregator-reopen "${FLUSH[@]}" STRATA_WORKERS= || return
  run 08-reopen "$VERIFY" l2-reopen "$OUT/07-aggregator-reopen.log"
  stop_aggregator
  expect_refusal 09-refuse-missing-bucket 'must exist before strata starts' STRATA_S3_BUCKET=missing
  expect_refusal 10-refuse-cache-dir-turned-off 'STRATA_SEGMENT_CACHE_MB=0 turns the cache off' \
    STRATA_SEGMENT_CACHE_DIR="$OUT/off" STRATA_SEGMENT_CACHE_MB=0
  run 11-no-warnings no_warnings
}

steps
summary
