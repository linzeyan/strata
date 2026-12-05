#!/usr/bin/env bash
# T9 (docs/testing.md): clients. examples/verify/clients.rs starts its own aggregator
# (<out>/aggregator.log) and drives it with psql, psycopg2 (examples/verify/clients.py), psycopg 3
# (clients_psycopg.py), pgjdbc (Clients.java) and tokio-postgres. Runs where the orb or tart
# cluster's aggregator does, which has them: scripts/orb/test.sh clients or scripts/tart/test.sh
# clients.
# Every step logs to <out>/<step>.log; a step/status summary is printed at the end.
set -u
LAYER=clients
EXPECTED_STEPS=6
source "$(dirname "$0")/lib.sh"

clients_present() {
  psql --version &&
    python3 -c 'import psycopg2; print("psycopg2", psycopg2.__version__)' &&
    python3 -c 'import psycopg; print("psycopg", psycopg.__version__)' &&
    java -version &&
    ls -l /usr/share/java/postgresql.jar || {
    echo "a client is missing: rerun scripts/$STRATA_CLUSTER/provision.sh"
    return 1
  }
}

steps() {
  if [ "$STRATA_CLUSTER" = docker ]; then
    echo "T9 runs its clients where the orb or tart cluster's aggregator does: run it with" \
      "scripts/orb/test.sh clients or scripts/tart/test.sh clients"
    return 1
  fi
  run 01-clients clients_present || return
  run 02-cluster cluster_up || return
  run 03-build build || return
  run 04-cert make_cert || return
  # clients.rs starts the aggregator with this environment.
  export "${TLS_ENV[@]}"
  run 05-checks "$VERIFY" clients-checks "$BIN" "$OUT"
  run 06-no-warnings no_warnings
}

steps
summary
