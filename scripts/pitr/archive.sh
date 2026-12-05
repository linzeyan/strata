#!/bin/sh
# archive_command = '/strata/pitr/archive.sh %p %f' (design.md D39). Archives one WAL file with
# every tool STRATA_WAL_ARCHIVE lists, comma-separated: cp (the default) into STRATA_WAL_DIR, by
# default archive/wal beside the data directory (Postgres runs this in it), outside what a recovery
# replaces; walg with wal-g wal-push (configured by its own WALG_* variables). Postgres retries the file until this
# exits 0, so a failure of any tool keeps it.
set -u
path=$1 file=$2
for tool in $(echo "${STRATA_WAL_ARCHIVE:-cp}" | tr ',' ' '); do
  case $tool in
  cp)
    dir=${STRATA_WAL_DIR:-$(dirname "$PWD")/archive/wal}
    mkdir -p "$dir" || exit 1
    if [ -f "$dir/$file" ]; then
      # Archived before a crash cut off the acknowledgement: the same file again is fine, another
      # one of the same name is not.
      cmp -s "$path" "$dir/$file" || exit 1
    else
      cp "$path" "$dir/$file.tmp" && mv "$dir/$file.tmp" "$dir/$file" || exit 1
    fi
    ;;
  walg) wal-g wal-push "$path" || exit 1 ;;
  *)
    echo "STRATA_WAL_ARCHIVE: unknown tool $tool" >&2
    exit 1
    ;;
  esac
done
