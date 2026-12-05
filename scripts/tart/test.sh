#!/usr/bin/env bash
# Runs verify suites on the tart cluster (scripts/tart/provision.sh makes it). Runs on the Mac: sends
# the working tree to the VM, runs each suite there with STRATA_CLUSTER=tart, and copies its logs
# back to target/tart/verify-<layer>, with the S3 server's log of the run as s3.log.
# STRATA_LEAF_COUNT, STRATA_S3 and STRATA_SOAK_SECS are passed through.
# Usage: scripts/tart/test.sh l1 l2 ...
set -u
cd "$(dirname "$0")/../.." || exit 1
VM=${STRATA_TART_VM:-vb-ubuntu-strata}
HOST=${STRATA_TART_USER:-$USER}@$(tart ip "$VM") || exit 1
S3=${STRATA_S3:-rustfs}

# What .gitignore leaves out stays out, and so the VM keeps its build output.
rsync -a --delete --exclude=/.git --filter=':- .gitignore' ./ "$HOST:strata/singlestore/" || exit 1
if ! ssh "$HOST" 'cat strata/crates.lock' | cmp -s - Cargo.lock; then
  echo "Cargo.lock changed since the crates were vendored: rerun scripts/tart/provision.sh"
  exit 1
fi
# The VM builds exactly this tree: the same digest of every file git would commit, on both sides.
files() { git ls-files -z --cached --others --exclude-standard; }
here=$(files | xargs -0 shasum -a 256 2>/dev/null | shasum -a 256 | awk '{print $1}')
there=$(files | ssh "$HOST" 'cd strata/singlestore && xargs -0 sha256sum 2>/dev/null | sha256sum' |
  awk '{print $1}')
if [ "$here" != "$there" ]; then
  echo "the tree on $VM ($there) is not this one ($here)"
  exit 1
fi
echo "tree $here on $VM"

results=()
fail=0
for layer in "$@"; do
  start=$(ssh "$HOST" 'date +%s')
  ssh -o ServerAliveInterval=30 "$HOST" "cd strata/singlestore && env PATH=\$HOME/.cargo/bin:\$PATH \
    STRATA_CLUSTER=tart STRATA_LEAF_COUNT=${STRATA_LEAF_COUNT:-2} STRATA_S3=$S3 \
    ${STRATA_SOAK_SECS:+STRATA_SOAK_SECS=$STRATA_SOAK_SECS} bash scripts/verify-$layer.sh" </dev/null
  code=$?
  mkdir -p target/tart
  rsync -a --delete "$HOST:strata/singlestore/target/tart/verify-$layer/" "target/tart/verify-$layer/"
  ssh "$HOST" "sudo journalctl -u $S3 --since @$start --no-pager" >"target/tart/verify-$layer/s3.log"
  results+=("verify-$layer $code")
  [ "$code" -eq 0 ] || fail=1
done
echo
printf '%s\n' "${results[@]}"
exit "$fail"
