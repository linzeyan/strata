#!/usr/bin/env bash
# L1 acceptance check (docs/roadmap.md, L1). Needs Docker.
# Every step logs to target/verify-l1/<step>.log; a step/status summary is printed at the end.
set -u
LAYER=l1
EXPECTED_STEPS=18
source "$(dirname "$0")/lib.sh"

# STRATA_PARTITIONS counts only when the cluster begins (D37): later boots route by meta's map.
map_partitions() {
  rg -q 'listening .* partitions=8 ' "$OUT/08-aggregator-partitions.log"
}

# A leaf's Postgres stopped and started again, as an operator restarts it.
restart_leaf1() {
  case $STRATA_CLUSTER in
  docker)
    docker compose restart leaf1 || return
    for _ in $(seq 60); do
      docker compose exec -T leaf1 pg_isready -q -h 127.0.0.1 && return 0
      sleep 0.5
    done
    return 1
    ;;
  orb) mac orb -m strata-leaf1 sudo pg_ctlcluster 17 main restart ;;
  tart) sudo pg_ctlcluster 17 leaf1 restart ;;
  esac
}

steps() {
  run 01-cluster cluster_up || return
  run 02-build build || return
  start_aggregator 03-aggregator || return
  run 04-checks "$VERIFY" l1-checks "$OUT/03-aggregator.log"
  stop_aggregator
  start_aggregator 05-aggregator-restart || return
  run 06-restart "$VERIFY" l1-restart
  stop_aggregator
  # One leaf, so one worker: the count check comes first.
  expect_refusal 07-refuse-missing-leaf 'neither in STRATA_LEAVES nor added by ADD LEAF' STRATA_LEAVES="$LEAF1" \
    STRATA_WORKERS="${STRATA_WORKERS%%,*}"
  start_aggregator 08-aggregator-partitions STRATA_PARTITIONS=16 || return
  run 09-partitions-from-meta "$VERIFY" l1-restart
  run 10-map-partitions map_partitions
  stop_aggregator
  run 11-cert make_cert || return
  expect_refusal 12-refuse-cert-alone 'STRATA_TLS_KEY' "${TLS_ENV[0]}"
  start_aggregator 13-aggregator-tls "${TLS_ENV[@]}" || return
  run 14-tls-handshake tls_handshake
  # Clients that do not ask for TLS are still served.
  run 15-plaintext "$VERIFY" l1-restart
  stop_aggregator
  run 16-restart-leaf restart_leaf1 || return
  run 17-prewarmed "$VERIFY" l1-prewarmed
  run 18-no-warnings no_warnings
}

steps
summary
