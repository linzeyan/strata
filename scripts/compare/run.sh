#!/usr/bin/env bash
# T14 (docs/testing.md): strata against Postgres, SQLite and SingleStore on three tart VMs of the
# same size (4 CPU, 8 GB), one engine each, run from the Mac:
#   vb-ubuntu-strata  the strata cluster (scripts/tart/provision.sh)
#   vb-ubuntu-ref     Postgres 17 and SQLite
#   vb-ubuntu-s2      SingleStore under Rosetta (scripts/compare/s2-provision.sh)
# Phases, in the order given:
#   setup   sends the tree and the corpora to every VM, builds compare and strata on the strata VM,
#           gives every VM that compare binary (sha256 checked), loads the SingleStore image
#   slt     the sqllogictest corpora on all three VMs at once (correctness only)
#   tpch    TPC-H SF ${COMPARE_SF:-1}, one VM at a time, nothing else running
#   oltp    the OLTP mix, one VM at a time
# SingleStore is x86-64 only: under Rosetta a query took 0.13 s at the median (one core, the VM
# swapping), so it runs part of the slt corpora and no benchmark, whose numbers would measure
# the emulation.
#   report  target/compare/results/*.md from what the phases brought back
# Logs: target/compare/run/<phase>-<vm>-<engine>.log; results under target/compare/results; a
# step/status summary at the end.
set -u
cd "$(dirname "$0")/../.." || exit 1
L=${DL_BIN:-$HOME/git/dev_docs/global_setting/skills/device-lab/bin}
STRATA_VM=vb-ubuntu-strata
REF_VM=vb-ubuntu-ref
S2_VM=vb-ubuntu-s2
S2_IMAGE=ghcr.io/singlestore-labs/singlestoredb-dev:latest
RUN=target/compare/run
RES=target/compare/results
CORPUS=target/compare/corpus
SF=${COMPARE_SF:-1}
mkdir -p "$RUN" "$RES"

names=()
codes=()
step() {
  local name=$1
  shift
  echo "+ $name"
  "$@" >"$RUN/$name.log" 2>&1
  local code=$?
  names+=("$name")
  codes+=("$code")
  return "$code"
}

host() { echo "ricky@$(tart ip "$1")"; }
on() {
  local vm=$1
  shift
  ssh -o ServerAliveInterval=30 "$(host "$vm")" "$@" </dev/null
}
# device-lab leases lapse after 30 idle minutes; the phases run longer than that.
touch_leases() {
  local vm
  for vm in "$@"; do "$L/tvm" sh "$vm" true >/dev/null || return; done
}
load_note() { echo "mac $(uptime | sed 's/.*load averages*: //')"; }

sync_vm() {
  local h
  h=$(host "$1")
  ssh "$h" 'mkdir -p strata/singlestore' || return
  rsync -a --delete --exclude=/.git --filter=':- .gitignore' ./ "$h:strata/singlestore/" || return
  # After the tree: on a VM without the tree's .gitignore yet, --delete removes target/.
  ssh "$h" 'mkdir -p strata/singlestore/target/compare/corpus' || return
  rsync -a --delete "$CORPUS/slt/" "$h:strata/singlestore/$CORPUS/slt/" || return
  rsync -a --delete tools/compare/corpus/features/ "$h:strata/singlestore/$CORPUS/features/"
}

build() {
  if ! on "$STRATA_VM" 'cat strata/compare-crates.lock' | cmp -s - tools/compare/Cargo.lock ||
    ! on "$STRATA_VM" 'cat strata/crates.lock' | cmp -s - Cargo.lock; then
    echo "the VM's vendored crates are stale: rerun scripts/tart/provision.sh"
    return 1
  fi
  on "$STRATA_VM" 'cd strata/singlestore && export PATH=$HOME/.cargo/bin:$PATH &&
    cargo build --release --bin strata && (cd tools/compare && cargo build --release)'
}

# The strata VM's binary on every VM, the same bytes: Ubuntu 26.04 on all three.
distribute() {
  local bin=tools/compare/target/release/compare vm sums
  mkdir -p target/compare/bin
  scp -q "$(host "$STRATA_VM"):strata/singlestore/$bin" target/compare/bin/compare-linux || return
  for vm in "$REF_VM" "$S2_VM"; do
    on "$vm" "mkdir -p strata/singlestore/tools/compare/target/release" || return
    scp -q target/compare/bin/compare-linux "$(host "$vm"):strata/singlestore/$bin" || return
  done
  sums=$(for vm in "$STRATA_VM" "$REF_VM" "$S2_VM"; do
    on "$vm" "sha256sum strata/singlestore/$bin" | awk -v vm="$vm" '{print $1, vm}'
  done)
  echo "$sums"
  [ "$(echo "$sums" | awk '{print $1}' | sort -u | wc -l)" -eq 1 ]
}

ref_setup() {
  # A clone of the strata VM: its nodes would share the VM with the Postgres being measured.
  on "$REF_VM" 'for c in meta leaf1 leaf2 leaf3; do sudo pg_dropcluster --stop 17 $c 2>/dev/null; done
    sudo systemctl stop rustfs s3dal; pg_lsclusters'
}

s2_image() {
  local id
  id=$(docker image inspect -f '{{.Id}}' "$S2_IMAGE") || return
  if [ "$(on "$S2_VM" "docker image inspect -f '{{.Id}}' $S2_IMAGE 2>/dev/null")" != "$id" ]; then
    docker save "$S2_IMAGE" | ssh "$(host "$S2_VM")" 'docker load' || return
  fi
  on "$S2_VM" "docker image inspect -f '{{.Id}} {{.Architecture}}' $S2_IMAGE"
}

# Runs a mode on a VM; brings its output directory back under $RES/<mode>.
strata_mode() {
  local mode=$1
  shift
  load_note
  on "$STRATA_VM" "cd strata/singlestore && env PATH=\$HOME/.cargo/bin:\$PATH STRATA_CLUSTER=tart \
    bash scripts/compare/strata.sh $mode $*"
  local code=$?
  load_note
  mkdir -p "$RES/$mode"
  rsync -a "$(host "$STRATA_VM"):strata/singlestore/target/tart/verify-compare-$mode/" \
    "$RES/$mode/strata/"
  return "$code"
}

engine_mode() {
  local vm=$1 engine=$2 mode=$3
  shift 3
  load_note
  on "$vm" "cd strata/singlestore && bash scripts/compare/engine.sh $engine $mode $*"
  local code=$?
  load_note
  mkdir -p "$RES/$mode"
  rsync -a "$(host "$vm"):strata/singlestore/target/compare/$engine-$mode/" "$RES/$mode/$engine/"
  return "$code"
}

slt() {
  local args="$CORPUS $CORPUS" pids=() code=0 pid
  # The whole corpora would take SingleStore about 13 hours under Rosetta.
  local s2_args="$CORPUS $CORPUS/features $CORPUS/slt/evidence $CORPUS/slt/index/between"
  touch_leases "$STRATA_VM" "$REF_VM" "$S2_VM" || return
  strata_mode slt "$args" >"$RUN/slt-strata.log" 2>&1 &
  pids+=($!)
  { engine_mode "$REF_VM" postgres slt "$args" && engine_mode "$REF_VM" sqlite slt "$args"; } \
    >"$RUN/slt-ref.log" 2>&1 &
  pids+=($!)
  engine_mode "$S2_VM" singlestore slt "$s2_args" >"$RUN/slt-singlestore.log" 2>&1 &
  pids+=($!)
  for pid in "${pids[@]}"; do wait "$pid" || code=1; done
  tail -n 6 "$RUN"/slt-*.log
  return "$code"
}

report() {
  local inputs=() e f
  for e in strata postgres sqlite singlestore; do
    f=$(ls "$RES/slt/$e/"*.jsonl 2>/dev/null | head -n 1)
    [ -n "$f" ] && inputs+=("$e=$f")
  done
  (cd tools/compare && cargo build --release) || return
  tools/compare/target/release/compare report "$RES" "${inputs[@]}" || return
  tools/compare/target/release/compare bench-report "$RES" "$RES"
}

for phase in "$@"; do
  case $phase in
  setup)
    step setup-touch touch_leases "$STRATA_VM" "$REF_VM" "$S2_VM" &&
      step setup-sync-strata sync_vm "$STRATA_VM" &&
      step setup-sync-ref sync_vm "$REF_VM" &&
      step setup-sync-s2 sync_vm "$S2_VM" &&
      step setup-build build &&
      step setup-distribute distribute &&
      step setup-ref ref_setup &&
      step setup-s2-image s2_image
    ;;
  slt) step slt slt ;;
  tpch)
    touch_leases "$STRATA_VM" "$REF_VM"
    step tpch-strata strata_mode tpch "$SF"
    touch_leases "$STRATA_VM" "$REF_VM"
    step tpch-postgres engine_mode "$REF_VM" postgres tpch "$SF"
    step tpch-sqlite engine_mode "$REF_VM" sqlite tpch "$SF"
    ;;
  oltp)
    touch_leases "$STRATA_VM" "$REF_VM"
    step oltp-strata strata_mode oltp
    touch_leases "$STRATA_VM" "$REF_VM"
    step oltp-postgres engine_mode "$REF_VM" postgres oltp
    step oltp-sqlite engine_mode "$REF_VM" sqlite oltp
    ;;
  report) step report report ;;
  *) echo "unknown phase $phase" ;;
  esac
done

echo
printf '%-28s %s\n' step status
fail=0
for i in "${!names[@]}"; do
  if [ "${codes[$i]}" -eq 0 ]; then status=ok; else status="FAIL (${codes[$i]})"; fail=1; fi
  printf '%-28s %s\n' "${names[$i]}" "$status"
done
exit "$fail"
