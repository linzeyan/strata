#!/usr/bin/env bash
# T17 and T18 (docs/testing.md): leaf and meta high availability (design.md D54, D56). Docker only:
# each leaf and meta get a standby (profile ha), and examples/verify/ha.rs kills, pauses and
# recreates the containers; T18's aggregators set STRATA_META_STANDBY themselves. The
# suite starts and kills its own aggregators, on 127.0.0.1:5433 (A) and :5434 (B), whose logs are
# <out>/NN-<a|b>-aggregator.log. Every step logs to <out>/<step>.log; a step/status summary is
# printed at the end.
set -u
LAYER=ha
EXPECTED_STEPS=3
source "$(dirname "$0")/lib.sh"
export COMPOSE_PROFILES=${COMPOSE_PROFILES:+$COMPOSE_PROFILES,}ha
export STRATA_LEAF_STANDBYS="host=127.0.0.1 port=5461 user=postgres,host=127.0.0.1 port=5462 user=postgres"
# How the leaves reach each other inside compose's network, as in scripts/verify-rebalance.sh.
export STRATA_LEAF_PEERS="host=leaf1 user=postgres,host=leaf2 user=postgres"
export STRATA_LEAF_STANDBY_PEERS="host=leaf1b user=postgres,host=leaf2b user=postgres"

steps() {
  if [ "$STRATA_CLUSTER" != docker ]; then
    echo "T17 recreates docker containers: run it on the docker cluster"
    return 1
  fi
  run 01-cluster cluster_up || return
  run 02-build build || return
  run 03-checks "$VERIFY" ha-checks "$BIN" "$OUT"
}

steps
summary
