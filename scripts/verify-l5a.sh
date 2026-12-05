#!/usr/bin/env bash
# L5a acceptance check (docs/roadmap.md, L5a): two-phase commit and recovery. Needs Docker.
# Every step logs to target/verify-l5a/<step>.log; a step/status summary is printed at the end.
set -u
LAYER=l5a
EXPECTED_STEPS=40
source "$(dirname "$0")/lib.sh"

# The aggregator started for case $2 must die at failpoint $3, leaving the statement in doubt;
# the next aggregator must resolve it at startup.
crash_case() {
  local n=$1 case=$2 failpoint=$3
  start_aggregator "$n-$case-aggregator" STRATA_FAILPOINT="$failpoint" || return
  run "$n-$case-crash" "$VERIFY" l5a-crash "$case"
  run "$n-$case-aborted" aggregator_aborted "$OUT/$n-$case-aggregator.log"
  start_aggregator "$n-$case-recovery-aggregator" || return
  run "$n-$case-recovered" "$VERIFY" l5a-recovered "$case" "$OUT/$n-$case-recovery-aggregator.log"
  stop_aggregator
}

# The aggregator exited abnormally after logging the failpoint.
aggregator_aborted() {
  wait "$AGG_PID"
  local code=$?
  AGG_PID=
  echo "aggregator exited with $code"
  [ "$code" -ne 0 ] && rg 'failpoint reached' "$1"
}

steps() {
  run 01-cluster cluster_up || return
  run 02-build build || return
  start_aggregator 03-aggregator STRATA_FLUSH_ROWS=500 STRATA_FLUSH_INTERVAL_MS=100 || return
  run 04-setup "$VERIFY" l5a-setup
  stop_aggregator
  crash_case 05 insert-prepare after_prepare || return
  crash_case 06 insert-decision after_decision || return
  crash_case 07 insert-first-commit after_first_commit || return
  crash_case 08 create-prepare after_prepare || return
  crash_case 09 create-decision after_decision || return
  crash_case 10 update-prepare after_prepare || return
  crash_case 11 update-decision after_decision || return
  run 12-no-warnings no_warnings
}

steps
summary
