#!/bin/sh
# recover.sh MILESTONE BEFORE, as postgres, with the node's Postgres stopped (design.md D39).
# Replaces PGDATA with the last base backup finished before BEFORE (UTC, as basebackup.sh names
# them: the milestone's time) by the first tool in STRATA_WAL_ARCHIVE, and sets it to recover from the
# archive to restore point MILESTONE and promote. Postgres does the rest when it starts; should the
# archive end before the restore point, it refuses to start.
set -u
milestone=$1 before=$2
pgdata=${PGDATA:-/var/lib/postgresql/data}
tool=$(echo "${STRATA_WAL_ARCHIVE:-cp}" | cut -d, -f1)
rm -rf "$pgdata" || exit 1
case $tool in
cp)
  base=${STRATA_BASE_DIR:-$(dirname "$pgdata")/archive/base}
  backup=
  for dir in $(ls "$base" | sort); do
    case $dir in *.tmp) continue ;; esac
    [ "$dir" \< "$before" ] && backup=$dir
  done
  if [ -z "$backup" ]; then
    echo "no base backup in $base before $before" >&2
    exit 1
  fi
  cp -a "$base/$backup" "$pgdata" || exit 1
  ;;
walg)
  # finish_time, the sixth column, as 2026-10-21T00:02:04Z: compared as the cp names are.
  backup=$(wal-g backup-list --detail 2>/dev/null | awk -v before="$before" '
    NR > 1 { t = $6; gsub(/[-:]/, "", t); if (t < before && t > best) { best = t; name = $1 } }
    END { print name }')
  if [ -z "$backup" ]; then
    echo "no wal-g base backup before $before" >&2
    exit 1
  fi
  wal-g backup-fetch "$pgdata" "$backup" || exit 1
  ;;
*)
  echo "STRATA_WAL_ARCHIVE: unknown tool $tool" >&2
  exit 1
  ;;
esac
chmod 700 "$pgdata"
cat >>"$pgdata/postgresql.auto.conf" <<CONF
restore_command = '/strata/pitr/restore.sh %f %p'
recovery_target_name = '$milestone'
recovery_target_action = 'promote'
CONF
touch "$pgdata/recovery.signal"
