#!/usr/bin/env bash
# T14 (docs/testing.md), strata's side: on an empty cluster (STRATA_CLUSTER, scripts/lib.sh), a
# release aggregator with the default settings, then one of
#   slt <root> <dir>...  sqllogictest corpora, results in <out>/strata.jsonl
#   tpch <sf>            TPC-H load and queries, <out>/tpch-strata.json and tpch-load-strata.json
#   oltp                 the OLTP mix, <out>/oltp-strata.json
# COMPARE is the compare binary (tools/compare). Every step logs to <out>/<step>.log; a step/status
# summary is printed at the end.
set -u
MODE=$1
LAYER=compare-$MODE
EXPECTED_STEPS=5
source "$(dirname "$0")/../lib.sh"
COMPARE=${COMPARE:-tools/compare/target/release/compare}
BIN=$TARGET/release/strata
URL="host=127.0.0.1 port=5433 user=postgres"

check() {
  case $MODE in
  slt) "$COMPARE" slt strata "$URL" "$OUT/strata.jsonl" "${@:2}" ;;
  tpch)
    "$COMPARE" tpch-load strata "$URL" "$2" >"$OUT/tpch-load-strata.json" &&
      "$COMPARE" tpch strata "$URL" "$OUT/tpch-strata.json"
    ;;
  oltp) "$COMPARE" oltp strata "$URL" "$OUT/oltp-strata.json" ;;
  *)
    echo "unknown mode $MODE"
    return 1
    ;;
  esac
}

steps() {
  run 01-cluster cluster_up || return
  run 02-build cargo build --release --bin strata || return
  # The defaults (src/main.rs) with compaction on, as a deployment runs; start_aggregator turns it
  # off for the layer checks.
  start_aggregator 03-aggregator STRATA_COMPACT_INTERVAL_MS=10000 || return
  run 04-compare check "$@"
  stop_aggregator
  run 05-no-warnings no_warnings
}

steps "$@"
summary
