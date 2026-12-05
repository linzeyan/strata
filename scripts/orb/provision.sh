#!/usr/bin/env bash
# Builds the OrbStack cluster that STRATA_CLUSTER=orb runs on (scripts/lib.sh). Runs on the Mac;
# safe to rerun.
#   strata-agg        builds and runs the aggregator and the checks; drives the others with `mac orb`
#   strata-meta       Postgres 17
#   strata-leaf1..3   Postgres 17; suites use leaf1 and leaf2 unless STRATA_LEAF_COUNT=3
#   strata-s3         RustFS, the binary from the docker-compose image
# Logs: target/orb/provision/<step>.log; a step/status summary is printed at the end.
set -u
cd "$(dirname "$0")/../.." || exit 1
REPO=$PWD
OUT=target/orb/provision
rm -rf "$OUT"
mkdir -p "$OUT"

MACHINES=(strata-agg strata-meta strata-leaf1 strata-leaf2 strata-leaf3 strata-s3)
PG_NODES=(strata-meta strata-leaf1 strata-leaf2 strata-leaf3)
# The Mac's toolchain, so both sides compile the code the same way.
RUST=$(rustc --version | awk '{print $2}')
RUSTFS_IMAGE=$(awk '/image: rustfs/ {print $2}' docker-compose.yml)

names=()
codes=()
record() { names+=("$1"); codes+=("$2"); }

run() {
  local name=$1
  shift
  "$@" >"$OUT/$name.log" 2>&1
  local code=$?
  record "$name" "$code"
  return "$code"
}

# Runs in the background; collect records the status once every job is waited for.
start() {
  local name=$1
  shift
  ("$@" >"$OUT/$name.log" 2>&1; echo $? >"$OUT/$name.code") &
}

collect() {
  local name
  for name in "$@"; do record "$name" "$(cat "$OUT/$name.code" 2>/dev/null || echo 1)"; done
}

machines() {
  local m
  for m in "${MACHINES[@]}"; do
    orb start "$m" 2>/dev/null || orb create debian:trixie "$m" || return
  done
}

# The same RustFS version as docker-compose, without a download.
rustfs_binary() {
  local id code
  id=$(docker create "$RUSTFS_IMAGE") || return
  docker cp "$id:/usr/bin/rustfs" "$OUT/rustfs"
  code=$?
  docker rm "$id" >/dev/null
  return "$code"
}

steps() {
  run 01-machines machines || return
  run 02-rustfs-binary rustfs_binary || return
  start 03-strata-agg orb -m strata-agg bash "$REPO/scripts/orb/agg-node.sh" "$RUST"
  local m
  for m in "${PG_NODES[@]}"; do
    start "04-$m" orb -m "$m" sudo bash "$REPO/scripts/orb/pg-node.sh"
  done
  start 05-strata-s3 orb -m strata-s3 sudo bash "$REPO/scripts/orb/s3-node.sh" "$REPO/$OUT/rustfs"
  wait
  collect 03-strata-agg "${PG_NODES[@]/#/04-}" 05-strata-s3
}

summary() {
  local fail=0 status i
  echo
  printf '%-28s %s\n' step status
  for i in "${!names[@]}"; do
    if [ "${codes[$i]}" -eq 0 ]; then status=ok; else status="FAIL (${codes[$i]})"; fail=1; fi
    printf '%-28s %s\n' "${names[$i]}" "$status"
  done
  return "$fail"
}

steps
summary
