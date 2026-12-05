#!/usr/bin/env bash
# T13 (docs/testing.md): point-in-time recovery on the docker cluster, whose nodes archive WAL with
# scripts/pitr (STRATA_ARCHIVE_MODE=on; STRATA_WAL_ARCHIVE picks the tools, cp by default). Base
# backups of every node, then examples/verify/pitr.rs makes milestone m1 and changes everything
# after it, every node is killed (SIGKILL: what it had not archived is lost with it, as in a
# disaster), scripts/pitr-restore.sh recovers every node to m1, and the checks find it as it was.
# The checks start their own aggregators, on 127.0.0.1:5433 (A) and :5434 (B). Every step logs to
# <out>/<step>.log; a step/status summary is printed at the end.
set -u
LAYER=pitr
EXPECTED_STEPS=10
source "$(dirname "$0")/lib.sh"
if [ "$STRATA_CLUSTER" != docker ]; then
  echo "verify-pitr.sh runs on the docker cluster only"
  exit 1
fi
export STRATA_ARCHIVE_MODE=on
case ,${STRATA_WAL_ARCHIVE:-cp}, in
*,walg,*)
  export STRATA_PG_IMAGE=strata-postgres-walg:17-pgvector
  walg=1
  ;;
*) walg= ;;
esac

# wal-g's image, which the cluster starts from, and its bucket; nothing for cp alone. Until the
# bucket exists, archiving fails and Postgres retries.
walg_image() {
  [ -z "$walg" ] || bash scripts/pitr/walg-image.sh
}
walg_bucket() {
  [ -n "$walg" ] || return 0
  curl -sf -X PUT --aws-sigv4 "aws:amz:$STRATA_S3_REGION:s3" \
    --user "$STRATA_S3_ACCESS_KEY:$STRATA_S3_SECRET_KEY" http://127.0.0.1:5490/strata-wal
}

base_backups() {
  local node
  for node in meta leaf1 leaf2; do
    docker compose exec -T -u postgres "$node" /strata/pitr/basebackup.sh || return
  done
}

steps() {
  run 01-walg-image walg_image || return
  run 02-cluster cluster_up || return
  run 03-walg-bucket walg_bucket || return
  run 04-build build || return
  run 05-base-backups base_backups || return
  run 06-before "$VERIFY" pitr-before "$BIN" "$OUT" || return
  # Base backups past m1, which recovery to m1 cannot start from: the restore picks the earlier ones.
  run 07-late-base-backups base_backups || return
  run 08-kill docker compose kill meta leaf1 leaf2 || return
  # Meta is killed too: the checks wrote down m1's time.
  run 09-restore bash scripts/pitr-restore.sh m1 --before "$(cat "$OUT/pitr-m1-time.txt")" || return
  run 10-after "$VERIFY" pitr-after "$BIN" "$OUT"
}

steps
summary
