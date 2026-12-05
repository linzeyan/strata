#!/usr/bin/env bash
# T14 (docs/testing.md), the other engines' side, on their VM: an empty engine, then the same modes
# as scripts/compare/strata.sh (slt <root> <dir>..., tpch <sf>, oltp).
#   postgres     a Postgres 17 cluster `ref` made as the strata leaves' are (scripts/orb/pg-reset.sh)
#   sqlite       a database file (slt: in memory, a new one per file)
#   singlestore  the singlestoredb-dev image under Rosetta (scripts/compare/s2-provision.sh)
# Logs in target/compare/<engine>-<mode>/<step>.log; a step/status summary is printed at the end.
# Usage: scripts/compare/engine.sh <engine> <mode> [args]
set -u
cd "$(dirname "$0")/../.." || exit 1
ENGINE=$1
MODE=$2
shift 2
OUT=target/compare/$ENGINE-$MODE
rm -rf "$OUT"
mkdir -p "$OUT"
COMPARE=${COMPARE:-tools/compare/target/release/compare}
S2_IMAGE=ghcr.io/singlestore-labs/singlestoredb-dev:latest
# Every port is on 127.0.0.1 of a VM only the Mac reaches: a fixed password is fine.
S2_PASSWORD=strata

names=()
codes=()
run() {
  local name=$1
  shift
  "$@" >"$OUT/$name.log" 2>&1
  local code=$?
  names+=("$name")
  codes+=("$code")
  return "$code"
}

up() {
  case $ENGINE in
  postgres) sudo bash scripts/orb/pg-reset.sh ref 127.0.0.1 ;;
  sqlite) rm -f "$OUT"/sqlite.db* ;;
  singlestore)
    docker rm -f s2 2>/dev/null
    docker run -d --name s2 --platform linux/amd64 -e ROOT_PASSWORD="$S2_PASSWORD" \
      -p 127.0.0.1:3306:3306 "$S2_IMAGE" || return
    # The image's health check runs a query; startup under Rosetta takes a few minutes.
    local status
    for _ in $(seq 300); do
      status=$(docker inspect -f '{{.State.Health.Status}}' s2)
      [ "$status" = healthy ] && break
      sleep 2
    done
    [ "$status" = healthy ] || { docker logs --tail 50 s2; return 1; }
    docker exec s2 singlestore -p"$S2_PASSWORD" -e 'CREATE DATABASE cmp; SELECT @@memsql_version' ||
      return
    # The corpora send almost every query once: compiling each (the default) took 0.1-0.16 s a
    # statement under Rosetta, four hours for slt. Interpreting gives the same answers.
    if [ "$MODE" = slt ]; then
      docker exec s2 singlestore -p"$S2_PASSWORD" -e "SET GLOBAL interpreter_mode = 'interpret'"
    fi
    ;;
  *)
    echo "unknown engine $ENGINE"
    return 1
    ;;
  esac
}

url() {
  case $ENGINE in
  postgres) echo "host=127.0.0.1 port=5432 user=postgres" ;;
  sqlite) if [ "$MODE" = slt ]; then echo :memory:; else echo "$OUT/sqlite.db"; fi ;;
  singlestore) echo "mysql://root:$S2_PASSWORD@127.0.0.1:3306/cmp" ;;
  esac
}

check() {
  local url
  url=$(url)
  case $MODE in
  slt) "$COMPARE" slt "$ENGINE" "$url" "$OUT/$ENGINE.jsonl" "$@" ;;
  tpch)
    "$COMPARE" tpch-load "$ENGINE" "$url" "$1" >"$OUT/tpch-load-$ENGINE.json" &&
      "$COMPARE" tpch "$ENGINE" "$url" "$OUT/tpch-$ENGINE.json"
    ;;
  oltp) "$COMPARE" oltp "$ENGINE" "$url" "$OUT/oltp-$ENGINE.json" ;;
  *)
    echo "unknown mode $MODE"
    return 1
    ;;
  esac
}

down() {
  case $ENGINE in
  postgres) sudo pg_ctlcluster 17 ref stop ;;
  sqlite) rm -f "$OUT"/sqlite.db* ;;
  singlestore) docker logs s2 >"$OUT/singlestore.log" 2>&1 && docker rm -f s2 ;;
  esac
}

steps() {
  run 01-up up || return
  run 02-compare check "$@"
  run 03-down down
}

steps "$@"
echo
printf '%-28s %s\n' step status
fail=0
for i in "${!names[@]}"; do
  if [ "${codes[$i]}" -eq 0 ]; then status=ok; else status="FAIL (${codes[$i]})"; fail=1; fi
  printf '%-28s %s\n' "${names[$i]}" "$status"
done
[ "${#names[@]}" -eq 3 ] || { echo "only ${#names[@]} of 3 steps ran"; fail=1; }
exit "$fail"
