# Shared by the verify-*.sh scripts: cluster endpoints, step bookkeeping, and the aggregator's
# lifecycle. The sourcing script sets LAYER and EXPECTED_STEPS first.
#
# STRATA_CLUSTER picks the cluster:
#   docker  docker-compose.yml on this machine (default); logs in target/verify-<layer>
#   orb     the OrbStack machines from scripts/orb/provision.sh; the script runs on strata-agg
#           (scripts/orb/test.sh starts it there); logs in target/orb/verify-<layer>.
#   tart    every node on one tart VM, from scripts/tart/provision.sh; the script runs there
#           (scripts/tart/test.sh starts it); logs in target/tart/verify-<layer>.
# On orb and tart, STRATA_LEAF_COUNT=3 adds strata-leaf3.
# STRATA_S3 picks the object storage on the docker and tart clusters: rustfs (default) or s3dal.

cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1

STRATA_CLUSTER=${STRATA_CLUSTER:-docker}
STRATA_S3=${STRATA_S3:-rustfs}
# STRATA_PORT_OFFSET moves every port of a docker cluster on this machine — compose's, the
# aggregator's, the workers' — so another worktree's cluster runs beside it (red-lanes.sh). Suites
# that name ports of their own (rebalance, ha, backup, pitr, aggs, workers) still need 0.
PORT_OFFSET=${STRATA_PORT_OFFSET:-0}
WORKER_PORT_BASE=$((5450 + PORT_OFFSET))
case $STRATA_CLUSTER in
docker)
  OUT=target/verify-$LAYER
  export STRATA_META_PORT=$((5440 + PORT_OFFSET)) STRATA_METAB_PORT=$((5460 + PORT_OFFSET))
  export STRATA_LEAF1_PORT=$((5441 + PORT_OFFSET)) STRATA_LEAF2_PORT=$((5442 + PORT_OFFSET))
  export STRATA_LEAF3_PORT=$((5443 + PORT_OFFSET)) STRATA_LEAF1B_PORT=$((5461 + PORT_OFFSET))
  export STRATA_LEAF2B_PORT=$((5462 + PORT_OFFSET)) STRATA_RUSTFS_PORT=$((5490 + PORT_OFFSET))
  export STRATA_S3DAL_PORT=$((5491 + PORT_OFFSET))
  [ "$PORT_OFFSET" = 0 ] || export STRATA_LISTEN=127.0.0.1:$((5433 + PORT_OFFSET))
  LEAF1="host=127.0.0.1 port=$STRATA_LEAF1_PORT user=postgres"
  export STRATA_META="host=127.0.0.1 port=$STRATA_META_PORT user=postgres"
  export STRATA_LEAVES="$LEAF1,host=127.0.0.1 port=$STRATA_LEAF2_PORT user=postgres"
  case $STRATA_S3 in
  rustfs) export STRATA_S3_ENDPOINT=http://127.0.0.1:$STRATA_RUSTFS_PORT ;;
  s3dal)
    export COMPOSE_PROFILES=s3dal
    export STRATA_S3_ENDPOINT=http://127.0.0.1:$STRATA_S3DAL_PORT
    ;;
  *)
    echo "unknown STRATA_S3: $STRATA_S3"
    exit 1
    ;;
  esac
  TARGET=target
  ;;
orb | tart)
  if [ "$STRATA_CLUSTER" = orb ] && [ "$STRATA_S3" != rustfs ]; then
    echo "STRATA_S3=$STRATA_S3: the orb cluster runs RustFS only"
    exit 1
  fi
  OUT=target/$STRATA_CLUSTER/verify-$LAYER
  # OrbStack names its machines; the tart VM's /etc/hosts names its nodes (scripts/tart/node.sh).
  DOMAIN=orb.local
  [ "$STRATA_CLUSTER" = tart ] && DOMAIN=tart.internal
  LEAF_NODES=()
  for i in $(seq "${STRATA_LEAF_COUNT:-2}"); do LEAF_NODES+=("strata-leaf$i"); done
  LEAF1="host=strata-leaf1.$DOMAIN user=postgres"
  STRATA_LEAVES=$LEAF1
  for node in "${LEAF_NODES[@]:1}"; do STRATA_LEAVES+=",host=$node.$DOMAIN user=postgres"; done
  export STRATA_LEAVES
  export STRATA_META="host=strata-meta.$DOMAIN user=postgres"
  export STRATA_S3_ENDPOINT=http://strata-s3.$DOMAIN:9000
  TARGET=target
  if [ "$STRATA_CLUSTER" = orb ]; then
    # The repo is shared with the Mac; Linux artifacts in its target/ would force a rebuild on
    # every switch between the two.
    export CARGO_TARGET_DIR=$HOME/strata-target
    TARGET=$CARGO_TARGET_DIR
  fi
  ;;
*)
  echo "unknown STRATA_CLUSTER: $STRATA_CLUSTER"
  exit 1
  ;;
esac
rm -rf "$OUT"
mkdir -p "$OUT"

export STRATA_PARTITIONS=8
# Read by the aggregators started here and by the checks; aggregators the checks start themselves
# get one each (common.rs). Under the target directory, which is local to the machine on orb too.
export STRATA_SEGMENT_CACHE_DIR=$TARGET/segment-cache/$LAYER
# A cache outlives its aggregator (design.md D24), but nothing in it is of the fresh cluster.
rm -rf "$STRATA_SEGMENT_CACHE_DIR" "$STRATA_SEGMENT_CACHE_DIR"-worker*
export STRATA_S3_BUCKET=strata
export STRATA_S3_REGION=us-east-1
export STRATA_S3_ACCESS_KEY=strata-access
export STRATA_S3_SECRET_KEY=strata-secret
BIN=$TARGET/debug/strata
VERIFY=$TARGET/debug/examples/verify

names=()
codes=()
record() { names+=("$1"); codes+=("$2"); }

run() {
  local name=$1
  shift
  "$@" >"$OUT/$name.log" 2>&1
  local code=$?
  record "$name" "$code"
  return "$code"
}

# Every node empty again (fresh containers and volumes, or reset machines), then the bucket. curl
# signs with SigV4 itself, so no S3 client is needed; until RustFS listens, curl fails to connect.
cluster_up() {
  case $STRATA_CLUSTER in
  docker) docker compose up -d --wait --force-recreate --renew-anon-volumes || return ;;
  orb) orb_reset || return ;;
  tart) tart_reset || return ;;
  esac
  local code
  for _ in $(seq 100); do
    code=$(curl -s -o /dev/null -w '%{http_code}' -X PUT \
      --aws-sigv4 "aws:amz:$STRATA_S3_REGION:s3" \
      --user "$STRATA_S3_ACCESS_KEY:$STRATA_S3_SECRET_KEY" \
      "$STRATA_S3_ENDPOINT/$STRATA_S3_BUCKET")
    [ "$code" = 200 ] && return 0
    sleep 0.2
  done
  echo "bucket $STRATA_S3_BUCKET not created (last status $code)"
  return 1
}

# Resets the nodes in parallel through the Mac (`mac orb`); a machine a fault left stopped is
# started first.
orb_reset() {
  local node pid pids=() code=0 tool
  # A T5 run that stopped midway may have left its network faults in place (faults.rs).
  for tool in iptables ip6tables; do sudo "$tool" -F STRATA_FAULT 2>/dev/null; done
  for node in strata-meta "${LEAF_NODES[@]}"; do
    reset_node "$node" pg-reset.sh &
    pids+=($!)
  done
  reset_node strata-s3 s3-reset.sh &
  pids+=($!)
  for pid in "${pids[@]}"; do wait "$pid" || code=1; done
  [ "$code" -eq 0 ] || return 1
  # What compose's --wait does: a reset right after a machine boots can race the cluster the boot
  # starts, so a node counts only once it accepts connections.
  for node in strata-meta "${LEAF_NODES[@]}"; do
    for _ in $(seq 60); do
      pg_isready -q -h "$node.orb.local" && continue 2
      sleep 0.5
    done
    echo "$node does not accept connections after its reset"
    return 1
  done
}

# Resets the nodes of the tart VM, where this runs, in parallel. pg_ctlcluster returns once a
# cluster accepts connections.
tart_reset() {
  local node pid pids=() code=0 tool
  # A T5 run that stopped midway may have left its network faults in place (faults.rs).
  for tool in iptables ip6tables; do sudo "$tool" -F STRATA_FAULT 2>/dev/null; done
  for node in strata-meta "${LEAF_NODES[@]}"; do
    # The cluster is the node without its prefix (faults.rs, pg_cluster).
    sudo bash scripts/orb/pg-reset.sh "${node#strata-}" \
      "$(getent hosts "$node.$DOMAIN" | awk '{print $1}')" &
    pids+=($!)
  done
  sudo bash scripts/tart/s3-reset.sh "$STRATA_S3" &
  pids+=($!)
  for pid in "${pids[@]}"; do wait "$pid" || code=1; done
  return "$code"
}

# OrbStack restarts its VM when other work asks it to; a reset while the machine still boots races
# the services the boot starts (a leaf's Postgres was left stopped). The wait reports `degraded`
# with a non-zero status, which does not matter here.
reset_node() {
  mac orb start "$1" || return
  mac orb -m "$1" systemctl is-system-running --wait >/dev/null
  mac orb -m "$1" sudo bash "$PWD/scripts/orb/$2"
}

# macOS checks a binary on its first run after cargo links it again, which every build does, even
# one with nothing to compile: 6 s for the 435 MB debug aggregator, past start_aggregator's 10 s
# under load. The build pays for it instead. Then the leaf workers start, from the new binary:
# every suite builds before it starts an aggregator.
build() {
  # STRATA_PREBUILT=1: the tree's binaries are built already (regress.sh --lanes builds them once
  # for suites running beside each other in one tree).
  if [ -z "${STRATA_PREBUILT:-}" ]; then
    cargo build --bin strata --example verify || return
  fi
  if [ "$(uname)" = Darwin ]; then
    env -i "$BIN" >/dev/null 2>&1
    env -i "$VERIFY" >/dev/null 2>&1
  fi
  [ "${STRATA_NO_WORKERS:-}" = 1 ] && return 0
  start_workers
}

WORKER_PIDS=()
# A worker per leaf (design.md D50), on this machine at 127.0.0.1:5451, 5452, ..., each with a
# segment cache of its own; STRATA_WORKERS names them for the aggregators. As many as
# STRATA_LEAVES lists when the suite builds: a suite adds its third leaf before that.
start_workers() {
  local leaves i workers=()
  IFS=, read -ra leaves <<<"$STRATA_LEAVES"
  for i in $(seq "${#leaves[@]}"); do
    start_worker "$i" || return
    workers+=("127.0.0.1:$((WORKER_PORT_BASE + i))")
  done
  STRATA_WORKERS=$(IFS=,; echo "${workers[*]}")
  export STRATA_WORKERS
}

# Starts worker $1, logging to $OUT/worker$1.log, a restart to worker$1-<n>.log; waits for it to
# listen.
start_worker() {
  local i=$1 log n=1
  log=$OUT/worker$i.log
  while [ -e "$log" ]; do
    n=$((n + 1))
    log=$OUT/worker$i-$n.log
  done
  STRATA_WORKER_LISTEN=127.0.0.1:$((WORKER_PORT_BASE + i)) \
    STRATA_SEGMENT_CACHE_DIR=$TARGET/segment-cache/$LAYER-worker$i \
    "$BIN" worker >"$log" 2>&1 &
  WORKER_PIDS[i]=$!
  for _ in $(seq 100); do
    rg -q 'worker listening' "$log" && return 0
    kill -0 "${WORKER_PIDS[i]}" 2>/dev/null || break
    sleep 0.1
  done
  echo "worker $i does not listen; see $log"
  return 1
}

stop_worker() {
  kill "${WORKER_PIDS[$1]}" 2>/dev/null
  wait "${WORKER_PIDS[$1]}" 2>/dev/null
  unset "WORKER_PIDS[$1]"
}

stop_workers() {
  local pid
  for pid in "${WORKER_PIDS[@]}"; do
    kill "$pid" 2>/dev/null
    wait "$pid" 2>/dev/null
  done
  WORKER_PIDS=()
}

AGG_PID=
# Starts the aggregator with extra env assignments from $2...; waits for it to listen.
# Compaction is off unless $2... turns it on: the layer checks count and skip the segments their
# flushes made, which compaction merges.
start_aggregator() {
  local name=$1 code=1
  shift
  env STRATA_COMPACT_INTERVAL_MS=3600000 "$@" "$BIN" >"$OUT/$name.log" 2>&1 &
  AGG_PID=$!
  for _ in $(seq 100); do
    if rg -q 'listening' "$OUT/$name.log"; then code=0; break; fi
    if ! kill -0 "$AGG_PID" 2>/dev/null; then
      # A signal leaves nothing in the log otherwise.
      wait "$AGG_PID"
      echo "aggregator exited with status $?" >>"$OUT/$name.log"
      break
    fi
    sleep 0.1
  done
  record "$name" "$code"
  return "$code"
}

stop_aggregator() {
  if [ -n "$AGG_PID" ]; then
    kill "$AGG_PID" 2>/dev/null
    wait "$AGG_PID" 2>/dev/null
    AGG_PID=
  fi
}
trap 'stop_aggregator; stop_workers' EXIT

# The aggregator must exit non-zero and log $2 when started with the env overrides in $3...
expect_refusal() {
  local name=$1 pattern=$2 pid code
  shift 2
  env "$@" "$BIN" >"$OUT/$name.log" 2>&1 &
  pid=$!
  for _ in $(seq 100); do
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.1
  done
  if kill -0 "$pid" 2>/dev/null; then
    kill "$pid"
    wait "$pid" 2>/dev/null
    echo "aggregator kept running" >>"$OUT/$name.log"
    record "$name" 1
    return 1
  fi
  wait "$pid"
  code=$?
  if [ "$code" -ne 0 ] && rg -q "$pattern" "$OUT/$name.log"; then
    record "$name" 0
  else
    record "$name" 1
  fi
}

# A self-signed certificate for 127.0.0.1 and localhost in $OUT/tls-{cert,key}.pem: clients that
# verify it use the certificate itself as the root.
make_cert() {
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 1 \
    -subj /CN=strata -addext subjectAltName=IP:127.0.0.1,DNS:localhost \
    -keyout "$OUT/tls-key.pem" -out "$OUT/tls-cert.pem"
}
TLS_ENV=(STRATA_TLS_CERT="$OUT/tls-cert.pem" STRATA_TLS_KEY="$OUT/tls-key.pem")

# A TLS handshake as Postgres clients start it (SSLRequest first), checking the certificate.
tls_handshake() {
  openssl s_client -starttls postgres -connect "${STRATA_LISTEN:-127.0.0.1:5433}" \
    -CAfile "$OUT/tls-cert.pem" -verify_return_error </dev/null
}

# Background work (flush, gc) reports failures only in the log, so a clean run must not have any.
# Prints the offending lines into the step log. The JDK sends a user_canceled alert before it closes
# every TLS 1.3 connection (JDK-8323517), and rustls warns about it in debug builds only, which
# these suites run. $1, when given, is a pattern of warnings the suite expects.
no_warnings() {
  ! rg 'WARN|ERROR' "$OUT"/*aggregator*.log "$OUT"/worker*.log |
    rg -v 'TLS alert warning received: .*UserCanceled' | rg -v "${1:-^\$}"
}

summary() {
  local fail=0 status i
  echo
  printf '%-28s %s\n' step status
  for i in "${!names[@]}"; do
    if [ "${codes[$i]}" -eq 0 ]; then status=ok; else status="FAIL (${codes[$i]})"; fail=1; fi
    printf '%-28s %s\n' "${names[$i]}" "$status"
  done
  if [ "${#names[@]}" -ne "$EXPECTED_STEPS" ]; then
    echo "only ${#names[@]} of $EXPECTED_STEPS steps ran"
    fail=1
  fi
  return "$fail"
}
