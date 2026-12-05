#!/bin/sh
# restore_command = '/strata/pitr/restore.sh %f %p' (design.md D39): the WAL file from the first
# tool in STRATA_WAL_ARCHIVE that has it. Not finding it is how recovery learns the archive ends.
set -u
file=$1 path=$2
for tool in $(echo "${STRATA_WAL_ARCHIVE:-cp}" | tr ',' ' '); do
  case $tool in
  cp)
    dir=${STRATA_WAL_DIR:-$(dirname "$PWD")/archive/wal}
    [ -f "$dir/$file" ] && cp "$dir/$file" "$path" && exit 0
    ;;
  walg) wal-g wal-fetch "$file" "$path" && exit 0 ;;
  esac
done
exit 1
