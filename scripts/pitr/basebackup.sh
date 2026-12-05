#!/bin/sh
# Takes a base backup of the node it runs on, as postgres, with every tool STRATA_WAL_ARCHIVE lists
# (design.md D39). cp: a plain copy with the WAL it needs, under STRATA_BASE_DIR in a directory
# named after the time it finished (UTC, sortable): recovery cannot stop before the end of its base
# backup, so recover.sh picks the last one named before the milestone. walg: wal-g backup-push.
# STRATA_BASE_KEEP=N (default 0: keep everything) then deletes all but the newest N base backups
# and the archived WAL only older ones need: cp with pg_archivecleanup, from the start of the
# oldest one kept; walg with wal-g delete retain FULL N. A milestone older than the oldest base
# backup kept cannot be recovered to any more.
set -u
pgdata=${PGDATA:-/var/lib/postgresql/data}
keep=${STRATA_BASE_KEEP:-0}
for tool in $(echo "${STRATA_WAL_ARCHIVE:-cp}" | tr ',' ' '); do
  case $tool in
  cp)
    base=${STRATA_BASE_DIR:-$(dirname "$pgdata")/archive/base}
    mkdir -p "$base" || exit 1
    # Left by a base backup cut off.
    rm -rf "$base/backup.tmp" || exit 1
    pg_basebackup -U postgres -D "$base/backup.tmp" -Fp -X fetch -c fast || exit 1
    name=$(date -u +%Y%m%dT%H%M%SZ)
    mv "$base/backup.tmp" "$base/$name" || exit 1
    echo "$base/$name"
    [ "$keep" -gt 0 ] || continue
    kept=0 oldest=
    for dir in $(ls "$base" | sort -r); do
      if [ $kept -lt "$keep" ]; then
        kept=$((kept + 1)) oldest=$dir
      else
        rm -rf "${base:?}/$dir" || exit 1
        echo "deleted base backup $base/$dir"
      fi
    done
    wal=$(sed -n 's/^START WAL LOCATION: .* (file \([0-9A-F]*\))$/\1/p' "$base/$oldest/backup_label")
    if [ -z "$wal" ]; then
      echo "no START WAL LOCATION in $base/$oldest/backup_label" >&2
      exit 1
    fi
    dir=${STRATA_WAL_DIR:-$(dirname "$pgdata")/archive/wal}
    mkdir -p "$dir" || exit 1
    pg_archivecleanup "$dir" "$wal" || exit 1
    echo "deleted archived WAL before $wal"
    ;;
  walg)
    wal-g backup-push "$pgdata" || exit 1
    [ "$keep" -gt 0 ] || continue
    wal-g delete retain FULL "$keep" --confirm || exit 1
    ;;
  *)
    echo "STRATA_WAL_ARCHIVE: unknown tool $tool" >&2
    exit 1
    ;;
  esac
done
