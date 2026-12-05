#!/usr/bin/env bash
# T5 (docs/testing.md): node faults. Stops, crashes and cuts off nodes of the orb or tart cluster
# while aggregators serve; examples/verify/faults.rs starts and kills its own aggregators, whose logs
# are <out>/NN-aggregator.log. Runs where the cluster's aggregator does: scripts/orb/test.sh faults
# or scripts/tart/test.sh faults. Every step logs to <out>/<step>.log; a step/status summary is
# printed at the end.
set -u
LAYER=faults
EXPECTED_STEPS=3
source "$(dirname "$0")/lib.sh"

steps() {
  if [ "$STRATA_CLUSTER" = docker ]; then
    echo "T5 injects faults into the nodes of the orb or tart cluster: run it with" \
      "scripts/orb/test.sh faults or scripts/tart/test.sh faults"
    return 1
  fi
  run 01-cluster cluster_up || return
  run 02-build build || return
  run 03-checks "$VERIFY" faults-checks "$BIN" "$OUT"
}

steps
summary
