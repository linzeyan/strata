#!/usr/bin/env bash
# Runs verify suites on the OrbStack cluster (scripts/orb/provision.sh builds it). Runs on the Mac;
# each suite runs on strata-agg with STRATA_CLUSTER=orb, so the aggregator and the checks run on
# Linux and reach every node over the network. STRATA_LEAF_COUNT=3 is passed through, and so is
# STRATA_SOAK_SECS when set (a shorter soak).
# Usage: scripts/orb/test.sh l1 l2 ...; suite logs are in target/orb/verify-<layer>.
set -u
cd "$(dirname "$0")/../.." || exit 1

# OrbStack is shared with other work, and a restart of its VM kills a suite midway. Such a run is
# reported as interrupted, not as a failure of strata.
boot_time() { orb -m strata-agg awk -v now="$(date +%s)" '{ printf "%d\n", now - $1 }' /proc/uptime; }

results=()
fail=0
for layer in "$@"; do
  booted=$(boot_time)
  orb -m strata-agg env STRATA_CLUSTER=orb STRATA_LEAF_COUNT="${STRATA_LEAF_COUNT:-2}" \
    ${STRATA_SOAK_SECS:+STRATA_SOAK_SECS="$STRATA_SOAK_SECS"} \
    bash -lc "cd '$PWD' && bash scripts/verify-$layer.sh"
  code=$?
  now=$(boot_time)
  if [ -z "$booted" ] || [ -z "$now" ] || [ $((now - booted)) -gt 5 ]; then
    results+=("verify-$layer $code INTERRUPTED: strata-agg restarted during the run; rerun it")
    fail=1
    continue
  fi
  results+=("verify-$layer $code")
  [ "$code" -eq 0 ] || fail=1
done
echo
printf '%s\n' "${results[@]}"
exit "$fail"
