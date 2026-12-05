#!/usr/bin/env bash
# T8 (docs/testing.md): scale. examples/verify/scale.rs starts its own aggregator
# (<out>/aggregator.log), loads ten million rows and reads the aggregator's peak memory from /proc,
# so it runs on Linux, the orb or tart cluster: scripts/orb/test.sh scale or scripts/tart/test.sh
# scale. A release build: the timings it records would otherwise measure debug DataFusion. Every
# step logs to <out>/<step>.log; a step/status summary is printed at the end.
set -u
LAYER=scale
EXPECTED_STEPS=4
source "$(dirname "$0")/lib.sh"

steps() {
  if [ "$STRATA_CLUSTER" = docker ]; then
    echo "T8 reads the aggregator's memory from /proc: run it with scripts/orb/test.sh scale or" \
      "scripts/tart/test.sh scale"
    return 1
  fi
  run 01-cluster cluster_up || return
  run 02-build cargo build --release --bin strata --example verify || return
  run 03-checks "$TARGET/release/examples/verify" scale-checks "$TARGET/release/strata" "$OUT"
  run 04-no-warnings no_warnings
}

steps
summary
