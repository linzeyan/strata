#!/usr/bin/env bash
# T6 (docs/testing.md): concurrency. examples/verify/concurrency.rs starts its own aggregator
# (<out>/aggregator.log) and races clients against each other and the flusher. Every step logs to
# <out>/<step>.log; a step/status summary is printed at the end.
set -u
LAYER=concurrency
EXPECTED_STEPS=3
source "$(dirname "$0")/lib.sh"

steps() {
  run 01-cluster cluster_up || return
  run 02-build build || return
  run 03-checks "$VERIFY" concurrency-checks "$BIN" "$OUT"
}

steps
summary
