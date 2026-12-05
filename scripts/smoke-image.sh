#!/usr/bin/env bash
# smoke-image.sh — run a strata image against the compose cluster (meta, two leaves, RustFS) and
# serve SQL through it: two leaf workers, then an aggregator using them, then a rowstore table
# written and read back. The image has no shell, so a missing library or a wrong default (the
# listen address) only shows when it serves.
#
# Usage:   scripts/smoke-image.sh <image> </dev/null      e.g. scripts/smoke-image.sh strata:dev
# Needs:   Docker with compose, and curl. The cluster runs as compose project strata-smoke on
#          ports 5440+SMOKE_OFFSET (default 700), so a dev cluster on the base ports may stay up.
# Output:  target/smoke-image/*.log (compose, workers, aggregator, the SQL); exit 0 if the query
#          read back what was written.
set -u
image=${1:?usage: smoke-image.sh <image>}
cd "$(dirname "$0")/.." || exit 2
OUT=target/smoke-image
rm -rf "$OUT" && mkdir -p "$OUT"
offset=${SMOKE_OFFSET:-700}
export COMPOSE_PROJECT_NAME=strata-smoke
export STRATA_META_PORT=$((5440 + offset)) STRATA_LEAF1_PORT=$((5441 + offset))
export STRATA_LEAF2_PORT=$((5442 + offset)) STRATA_RUSTFS_PORT=$((5490 + offset))
net=${COMPOSE_PROJECT_NAME}_default
pg_image=$(sed -n 's/.*image: \${STRATA_PG_IMAGE:-\(.*\)}$/\1/p' docker-compose.yml | head -1)

cleanup() {
  for c in smoke-aggregator smoke-worker1 smoke-worker2; do
    docker logs "$c" >"$OUT/$c.log" 2>&1
    docker rm -f "$c" >/dev/null 2>&1
  done
  docker compose logs >"$OUT/compose.log" 2>&1
  docker compose down -v >/dev/null 2>&1
}
trap cleanup EXIT

fail() { echo "smoke-image: $*" >&2; exit 1; }

# The same S3 settings for workers and the aggregator: RustFS's keys from docker-compose.yml.
s3=(-e STRATA_S3_ENDPOINT=http://rustfs:9000 -e STRATA_S3_BUCKET=strata
  -e STRATA_S3_ACCESS_KEY=strata-access -e STRATA_S3_SECRET_KEY=strata-secret)

docker compose up -d --wait meta leaf1 leaf2 rustfs >"$OUT/compose-up.log" 2>&1 ||
  fail "compose up failed; see $OUT/compose-up.log"
# strata refuses to start without its bucket; curl signs the PUT itself (as scripts/lib.sh).
for _ in $(seq 100); do
  code=$(curl -s -o /dev/null -w '%{http_code}' -X PUT --aws-sigv4 "aws:amz:us-east-1:s3" \
    --user strata-access:strata-secret "http://127.0.0.1:$STRATA_RUSTFS_PORT/strata")
  [ "$code" = 200 ] && break
  sleep 0.2
done
[ "$code" = 200 ] || fail "bucket not created (last status $code)"

# Waits up to 30 s for container $1 to log $2; fails early when the container has exited.
wait_log() {
  for _ in $(seq 150); do
    [[ $(docker logs "$1" 2>&1) == *"$2"* ]] && return 0
    [ "$(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null)" = true ] || break
    sleep 0.2
  done
  docker logs "$1" 2>&1 | tail -20 >&2
  fail "$1 did not log '$2'"
}

for i in 1 2; do
  docker run -d --name "smoke-worker$i" --network "$net" "${s3[@]}" "$image" worker >/dev/null ||
    fail "worker $i did not start"
  wait_log "smoke-worker$i" 'worker listening'
done

docker run -d --name smoke-aggregator --network "$net" "${s3[@]}" \
  -e "STRATA_META=host=meta user=postgres" \
  -e "STRATA_LEAVES=host=leaf1 user=postgres,host=leaf2 user=postgres" \
  -e STRATA_WORKERS=smoke-worker1:5450,smoke-worker2:5450 \
  "$image" >/dev/null || fail "aggregator did not start"

# Through the Postgres client of the leaves' image, on the compose network: the aggregator's
# default listen address is the one under test.
psql() {
  docker run --rm -i --network "$net" "$pg_image" \
    psql -h smoke-aggregator -p 5433 -U postgres -v ON_ERROR_STOP=1 -At "$@"
}
for _ in $(seq 60); do
  psql -c 'SELECT 1' >"$OUT/ready.log" 2>&1 </dev/null && break
  [ "$(docker inspect -f '{{.State.Running}}' smoke-aggregator)" = true ] || break
  sleep 1
done
psql -c 'SELECT 1' >/dev/null 2>&1 </dev/null || {
  docker logs smoke-aggregator 2>&1 | tail -20 >&2
  fail "the aggregator does not answer"
}

psql >"$OUT/sql.log" 2>&1 <<'SQL' || fail "SQL failed; see $OUT/sql.log"
CREATE TABLE smoke (k int PRIMARY KEY, v text);
INSERT INTO smoke VALUES (1, 'a'), (2, 'b'), (3, 'c');
SELECT count(*), string_agg(v, ',' ORDER BY k) FROM smoke;
SQL
got=$(tail -1 "$OUT/sql.log")
[ "$got" = "3|a,b,c" ] || fail "read back '$got', want '3|a,b,c'"
echo "smoke-image: $image served SQL (3|a,b,c)"
