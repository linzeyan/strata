#!/usr/bin/env bash
# T11 (docs/testing.md): REBALANCE PARTITIONS onto a third leaf. examples/verify/rebalance.rs starts
# and kills its own aggregators, on 127.0.0.1:5433 (A), :5434 (B) and :5435 (C), whose logs are
# <out>/NN-<a|b|c>-aggregator.log. Every step logs to <out>/<step>.log; a step/status summary is
# printed at the end.
set -u
LAYER=rebalance
EXPECTED_STEPS=3
STRATA_LEAF_COUNT=3
source "$(dirname "$0")/lib.sh"
if [ "$STRATA_CLUSTER" = docker ]; then
  export COMPOSE_PROFILES=${COMPOSE_PROFILES:+$COMPOSE_PROFILES,}leaf3
  export STRATA_LEAVES="$STRATA_LEAVES,host=127.0.0.1 port=5443 user=postgres"
  # A leaf replicating a partition connects to the other from inside compose's network, where the
  # leaves go by their service names.
  export STRATA_LEAF_PEERS="host=leaf1 user=postgres,host=leaf2 user=postgres,host=leaf3 user=postgres"
fi

steps() {
  run 01-cluster cluster_up || return
  run 02-build build || return
  run 03-checks "$VERIFY" rebalance-checks "$BIN" "$OUT"
}

steps
summary
