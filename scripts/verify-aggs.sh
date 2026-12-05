#!/usr/bin/env bash
# T7 (docs/testing.md): two aggregators on one cluster. examples/verify/aggs.rs starts, freezes and
# kills its own aggregators, on 127.0.0.1:5433 (A) and :5434 (B), whose logs are
# <out>/NN-<a|b>-aggregator.log. Every step logs to <out>/<step>.log; a step/status summary is
# printed at the end.
set -u
LAYER=aggs
EXPECTED_STEPS=3
source "$(dirname "$0")/lib.sh"

steps() {
  run 01-cluster cluster_up || return
  run 02-build build || return
  run 03-checks "$VERIFY" aggs-checks "$BIN" "$OUT"
}

steps
summary
