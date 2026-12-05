#!/usr/bin/env bash
# Object privileges (design.md D80), the part of T4 (docs/testing.md) that verify-sql.sh also
# runs: GRANT, REVOKE, ALTER ... OWNER TO, the catalogs and DROP ROLE's dependencies compared with
# plain Postgres. On its own for quick runs and red proofs. Needs a cluster (STRATA_CLUSTER,
# scripts/lib.sh). Every step logs to <out>/<step>.log; a step/status summary is printed at the end.
set -u
LAYER=privileges
EXPECTED_STEPS=5
source "$(dirname "$0")/lib.sh"

steps() {
  run 01-cluster cluster_up || return
  run 02-build build || return
  start_aggregator 03-aggregator || return
  run 04-checks "$VERIFY" privileges-checks
  stop_aggregator
  run 05-no-warnings no_warnings
}

steps
summary
