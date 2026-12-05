#!/usr/bin/env bash
# pitr-restore.sh MILESTONE [--before UTC] [LEAF...]: recovers meta, leaf1, leaf2 and the extra
# LEAFs (leaf3) of
# the docker cluster to MILESTONE (design.md D39), one node at a time: stops it, has
# scripts/pitr/recover.sh replace its data directory with the last base backup before the
# milestone in a container sharing its volume, and starts it, which replays the archive to the
# milestone's restore point and promotes. Stop the aggregators first; start them once this
# returns. Prints each step; exits non-zero on the first that fails.
#
# The base backup must be from before the milestone, whose time (UTC, YYYYMMDDTHHMMSSZ) comes from
# --before, else from the name of an automatic milestone, else from meta, which must then be up:
# after a disaster meta may be gone with the rest.
#
# pitr-restore.sh --at TIME [LEAF...] recovers to the last milestone made at or before TIME (a
# timestamptz, such as '2026-12-05 10:00:00Z'), which meta lists and so must be up: the nodes are
# consistent with each other at milestones only (D39).
set -u
cd "$(dirname "$0")/.." || exit 1
usage="usage: $0 MILESTONE [--before UTC] [LEAF...] | $0 --at TIME [LEAF...]"
[ $# -ge 1 ] || { echo "$usage"; exit 2; }
before=
if [ "$1" = --at ]; then
  at=${2:-}
  [ -n "$at" ] || { echo "$usage"; exit 2; }
  shift 2
  case $at in
  *[!0-9TZ:.+\ -]*)
    echo "--at $at: not a time"
    exit 2
    ;;
  esac
  found=$(docker compose exec -T meta psql -U postgres -Atc \
    "SELECT name || ' ' || to_char(created_at AT TIME ZONE 'UTC', 'YYYYMMDD\"T\"HH24MISS\"Z\"') \
     FROM strata_milestones WHERE created_at <= '$at'::timestamptz \
     ORDER BY created_at DESC LIMIT 1") || exit 1
  if [ -z "$found" ]; then
    echo "no milestone at or before $at"
    exit 1
  fi
  milestone=${found% *}
  before=${found##* }
  echo "the last milestone at or before $at is $milestone"
else
  milestone=$1
  shift
fi
if [ -z "$before" ] && [ "${1:-}" = --before ]; then
  before=${2:-}
  shift 2
fi
nodes=(meta leaf1 leaf2 "$@")

case $before:$milestone in
:auto_*)
  # auto_20261021T101010.123Z (src/pitr.rs)
  before=${milestone#auto_}
  before=${before%%.*}Z
  ;;
:*)
  before=$(docker compose exec -T meta psql -U postgres -Atc \
    "SELECT to_char(created_at AT TIME ZONE 'UTC', 'YYYYMMDD\"T\"HH24MISS\"Z\"') \
     FROM strata_milestones WHERE name = '$milestone'") || exit 1
  ;;
esac
if [ -z "$before" ]; then
  echo "no time for milestone $milestone: meta does not have it; pass --before"
  exit 1
fi
echo "milestone $milestone made at $before"

for node in "${nodes[@]}"; do
  container=$(docker compose ps -a -q "$node")
  [ -n "$container" ] || { echo "$node has no container"; exit 1; }
  # The node's own image, environment (PGDATA, the archive's tools and their settings) and network,
  # where wal-g reaches RustFS.
  image=$(docker inspect -f '{{.Config.Image}}' "$container") || exit 1
  network=$(docker inspect -f '{{range $name, $_ := .NetworkSettings.Networks}}{{$name}}{{end}}' "$container") || exit 1
  env=$(mktemp) || exit 1
  docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$container" >"$env" || exit 1
  docker compose stop "$node" || exit 1
  docker run --rm --user postgres --volumes-from "$container" --env-file "$env" \
    --network "$network" --entrypoint /strata/pitr/recover.sh "$image" "$milestone" "$before"
  code=$?
  rm -f "$env"
  [ $code = 0 ] || exit 1
  docker compose start "$node" || exit 1
  recovered=
  for _ in $(seq 240); do
    state=$(docker compose exec -T "$node" psql -U postgres -Atc 'SELECT pg_is_in_recovery()' 2>/dev/null)
    [ "$state" = f ] && { recovered=1; break; }
    sleep 0.5
  done
  if [ -z "$recovered" ]; then
    echo "$node did not finish recovering to $milestone; its log:"
    docker compose logs --tail 30 "$node"
    exit 1
  fi
  echo "$node recovered to $milestone"
done
