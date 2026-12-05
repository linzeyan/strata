#!/usr/bin/env bash
# T12 (docs/testing.md): BACKUP DATABASE and RESTORE DATABASE. examples/verify/backup.rs starts and
# kills its own aggregators, on 127.0.0.1:5433 (A), :5434 (B) and :5435 (C), whose logs are
# <out>/NN-<a|b|c>-aggregator.log; it backs up into strata's bucket and into strata-backup, which
# 02-bucket makes. Every step logs to <out>/<step>.log; a step/status summary is printed at the end.
set -u
LAYER=backup
EXPECTED_STEPS=4
STRATA_LEAF_COUNT=3
source "$(dirname "$0")/lib.sh"
if [ "$STRATA_CLUSTER" = docker ]; then
  export COMPOSE_PROFILES=${COMPOSE_PROFILES:+$COMPOSE_PROFILES,}leaf3
  export STRATA_LEAVES="$STRATA_LEAVES,host=127.0.0.1 port=5443 user=postgres"
  # The checks rebalance onto the third leaf, which replicates from the others inside compose's
  # network, where the leaves go by their service names.
  export STRATA_LEAF_PEERS="host=leaf1 user=postgres,host=leaf2 user=postgres,host=leaf3 user=postgres"
fi

backup_bucket() {
  curl -sf -X PUT --aws-sigv4 "aws:amz:$STRATA_S3_REGION:s3" \
    --user "$STRATA_S3_ACCESS_KEY:$STRATA_S3_SECRET_KEY" "$STRATA_S3_ENDPOINT/strata-backup"
}

steps() {
  run 01-cluster cluster_up || return
  run 02-bucket backup_bucket || return
  run 03-build build || return
  run 04-checks "$VERIFY" backup-checks "$BIN" "$OUT"
}

steps
summary
