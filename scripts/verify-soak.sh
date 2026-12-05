#!/usr/bin/env bash
# T10 (docs/testing.md): soak. examples/verify/soak.rs starts its own aggregator, runs a mixed load
# for STRATA_SOAK_SECS (default 1800) while it injects T5's faults into the orb or tart cluster,
# then checks the data: scripts/orb/test.sh soak or scripts/tart/test.sh soak. A release build, as
# an application would run. The faults make the aggregator log warnings, so unlike the quiet suites
# there is no no-warnings step: as in T5, the checks judge what the faults left behind. Every step
# logs to <out>/<step>.log; a step/status summary is printed at the end.
set -u
LAYER=soak
EXPECTED_STEPS=3
source "$(dirname "$0")/lib.sh"

steps() {
  if [ "$STRATA_CLUSTER" = docker ]; then
    echo "T10 injects faults into the nodes of the orb or tart cluster: run it with" \
      "scripts/orb/test.sh soak or scripts/tart/test.sh soak"
    return 1
  fi
  run 01-cluster cluster_up || return
  run 02-build cargo build --release --bin strata --example verify || return
  run 03-checks "$TARGET/release/examples/verify" soak-checks "$TARGET/release/strata" "$OUT"
}

steps
summary
