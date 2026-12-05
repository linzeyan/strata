#!/usr/bin/env bash
# Makes the tart VM the cluster STRATA_CLUSTER=tart runs on (scripts/lib.sh, scripts/tart/node.sh).
# Runs on the Mac; safe to rerun, and needed again when Cargo.lock changes. The VM is
# STRATA_TART_VM (default vb-ubuntu-strata): Ubuntu arm64, running, where the ssh user
# (STRATA_TART_USER, default $USER) has a key and passwordless sudo. Its network is slow, so the
# crates are vendored here and the S3 servers come from the docker-compose images.
# Logs: target/tart/provision/<step>.log; a step/status summary is printed at the end.
set -u
cd "$(dirname "$0")/../.." || exit 1
OUT=target/tart/provision
rm -rf "$OUT"
mkdir -p "$OUT"

VM=${STRATA_TART_VM:-vb-ubuntu-strata}
HOST=${STRATA_TART_USER:-$USER}@$(tart ip "$VM") || exit 1
# The Mac's toolchain, so both sides compile the code the same way.
RUST=$(rustc --version | awk '{print $2}')
RUSTFS_IMAGE=$(awk '/image: rustfs/ {print $2}' docker-compose.yml)
S3DAL_IMAGE=$(awk '/image: .*s3dal/ {print $2}' docker-compose.yml)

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

# $1 from image $2 into target/tart/bin.
extract() {
  local id code
  id=$(docker create "$2") || return
  docker cp "$id:$1" target/tart/bin/
  code=$?
  docker rm "$id" >/dev/null
  return "$code"
}

binaries() {
  mkdir -p target/tart/bin &&
    extract /usr/bin/rustfs "$RUSTFS_IMAGE" &&
    extract /usr/local/bin/s3dal "$S3DAL_IMAGE"
}

# Into ~/strata/crates, which the config one level above the tree points cargo to, with those of
# tools/compare (T14); the lock files they were vendored for go along, so test.sh and
# scripts/compare/run.sh can tell when they are stale.
crates() {
  rm -rf target/tart/crates
  cargo vendor --locked --offline --versioned-dirs --sync tools/compare/Cargo.toml \
    target/tart/crates >/dev/null || return
  rsync -a --delete target/tart/crates/ "$HOST:strata/crates/" || return
  rsync -a Cargo.lock "$HOST:strata/crates.lock" || return
  rsync -a tools/compare/Cargo.lock "$HOST:strata/compare-crates.lock" || return
  ssh "$HOST" 'mkdir -p strata/.cargo && cat >strata/.cargo/config.toml' <<'EOF'
[source.crates-io]
replace-with = "vendored-sources"

[source.vendored-sources]
directory = "crates"
EOF
}

node() {
  rsync -a target/tart/bin/ scripts/tart/node.sh "$HOST:strata/bin/" || return
  ssh "$HOST" 'sudo bash "$HOME/strata/bin/node.sh" "$HOME/strata/bin"' </dev/null
}

# The pinned toolchain for the tree alone: other work on the VM keeps its default.
rust() {
  ssh "$HOST" "set -e; [ -x ~/.cargo/bin/rustup ] || {
      curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs -o /tmp/rustup.sh
      sh /tmp/rustup.sh -y --profile minimal --default-toolchain none; }
    ~/.cargo/bin/rustup toolchain install $RUST --profile minimal
    mkdir -p ~/strata && cd ~/strata && ~/.cargo/bin/rustup override set $RUST"
}

steps() {
  run 01-ssh ssh -o BatchMode=yes "$HOST" true || return
  run 02-binaries binaries || return
  run 03-crates crates || return
  run 04-node node || return
  run 05-rust rust
}

summary() {
  local fail=0 status i
  echo
  printf '%-28s %s\n' step status
  for i in "${!names[@]}"; do
    if [ "${codes[$i]}" -eq 0 ]; then status=ok; else status="FAIL (${codes[$i]})"; fail=1; fi
    printf '%-28s %s\n' "${names[$i]}" "$status"
  done
  return "$fail"
}

steps
summary
