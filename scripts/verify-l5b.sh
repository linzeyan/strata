#!/usr/bin/env bash
# L5b acceptance check (docs/roadmap.md, L5b): CREATE / DROP INDEX. Needs Docker.
# Every step logs to target/verify-l5b/<step>.log; a step/status summary is printed at the end.
set -u
LAYER=l5b
EXPECTED_STEPS=5
source "$(dirname "$0")/lib.sh"

steps() {
  run 01-cluster cluster_up || return
  run 02-build build || return
  start_aggregator 03-aggregator || return
  run 04-checks "$VERIFY" l5b-checks
  stop_aggregator
  run 05-no-warnings no_warnings
}

steps
summary
