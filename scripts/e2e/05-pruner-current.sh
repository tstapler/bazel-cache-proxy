#!/usr/bin/env bash
# Scenario 5a: the repo's cache pruner (tools/ci/prune-actions-caches.py, current version, run
# unmodified against the fake service) must leave a live proxy chain alone, and when it does
# remove entries by age the next restore must stay consistent. Measures the hit rate each time.
. "$(dirname "$0")/lib.sh"
e2e_init 05-pruner-current
PACKS=('max_pack_bytes = "1 MiB"')
require_pruner "$PRUNER_CURRENT_SHA"; pruner=$PRUNER_PATH
install_gh_shim
build_chain
chain_keys=$(fake_count -pack-)
log "chain: $(fake_count -manifest-) manifests, $chain_keys packs"
assert_eq "$(fake_count -manifest-)" 3 "manifests in the chain"

check_restore() { # label expected-executed
  RUN_ID=9 proxy_start v 19090 "${PACKS[@]}"
  bazel_run "$1" v
  assert_build_ok "$1"
  assert_eq "$(bep_executed "$1")" "$2" "$1: actions executed locally"
  assert_eq "$(pstat v '.cas_get.miss')" 0 "$1: CAS misses"
  assert_eq "$(pstat v '.restore_degraded')" 0 "$1: restore degraded"
  assert_no_breaker "$1"
  summarize "$1" v
  proxy_stop v
}

# A: a fresh chain on the default branch: nothing may be removed.
run_pruner "$pruner" --apply
assert_eq "$(grep -c . <<<"$PRUNED" || true)" 0 "entries removed from a fresh chain"
check_restore after-fresh-prune 0

# B: everything is 8 days old, but a run restored the newest chain just now (as every CI run
# does). Only what no run reads, the two superseded manifests, may go.
fake "age?match=e2e-&days=8" -X POST >/dev/null
proxy_start t 19090 "${PACKS[@]}"; proxy_stop t # restores (and so touches) the newest chain
run_pruner "$pruner" --apply
assert_eq "$(grep -c -- '-manifest-' <<<"$PRUNED" || true)" 2 "superseded manifests removed"
assert_eq "$(grep -c -- '-pack-' <<<"$PRUNED" || true)" 0 "packs removed while the newest manifest lists them"
assert_eq "$(fake_count -pack-)" "$chain_keys" "packs left"
check_restore after-age-prune 0

# C: nothing has read the chain for 8 days: all of it may go, and the next run starts cold.
fake "age?match=e2e-&days=8" -X POST >/dev/null
run_pruner "$pruner" --apply
assert_eq "$(fake_count e2e-)" 0 "entries left after the whole chain went idle"
RUN_ID=10 proxy_start cold 19090 "${PACKS[@]}"
bazel_run cold-after-idle cold
assert_build_ok cold-after-idle
assert_eq "$(bep_hits cold-after-idle)" 0 "remote hits after the chain was pruned"
assert_ge "$(bep_executed cold-after-idle)" 190 "actions re-executed from scratch"
proxy_flush cold
assert_eq "$FLUSH_CODE" 200 "republishing flush HTTP status"
assert_ge "$(fake_count -manifest-)" 1 "chain republished"
