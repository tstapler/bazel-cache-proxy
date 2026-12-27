#!/usr/bin/env bash
# Scenario 5b: regression for tstapler/stapler-squad#2172. Before that fix the pruner kept only the
# newest two packs of each flush ("-pack-<run>-<attempt>-<nonce>-f<n>-<i>" looked like a run-id
# family), so the newest manifest listed packs that were gone. Replays that damage and checks what
# the proxy and Bazel do with it. Correctness (exit code, output hashes) must hold with any proxy;
#
. "$(dirname "$0")/lib.sh"
e2e_init 05-pruner-legacy
PACKS=('max_pack_bytes = "1 MiB"')
require_pruner "$PRUNER_LEGACY_SHA"; pruner=$PRUNER_PATH
install_gh_shim
build_chain

run_pruner "$pruner" --apply
assert_ge "$(grep -c -- '-pack-' <<<"$PRUNED" || true)" 1 "packs the legacy pruner removed (the bug this replays)"
assert_eq "$(grep -c -- '-manifest-' <<<"$PRUNED" || true)" 0 "manifests the legacy pruner removed"

RUN_ID=9 proxy_start v 19090 "${PACKS[@]}"
log "restore: $(proxy_stats v | jq -c '{restore_packs,restore_blobs,restore_packs_dropped,restore_degraded}')"
set_salt salt-3
bazel_publish damaged v # "healed" below replays exactly what this build uploaded
assert_eq "$BZ_RC" 0 "bazel exit code with the pruned chain"
assert_eq "$(bep_failed_tests damaged)" 0 "failing tests with the pruned chain"
assert_same_blobs chain-3 damaged
summarize damaged v
total=$(( $(bep_hits damaged) + $(bep_executed damaged) ))
log "hit rate after the legacy pruner: $(bep_hits damaged)/$total actions"
assert_eq "$(pstat v '.cas_get.miss')" 0 "CAS misses (no result may be served without its outputs)"
# The proxy notices the loss when it restores (packs dropped) and, for anything that slips through,
# withholds results whose outputs are missing (dangling_ac_dropped, 0 in current main).
assert_ge "$(pstat v '.restore_packs_dropped')" 1 "packs the restore found missing"
assert_no_breaker damaged
proxy_flush v
assert_eq "$FLUSH_CODE" 200 "healing flush HTTP status"
proxy_stop v
RUN_ID=11 proxy_start w 19090 "${PACKS[@]}"
bazel_run healed w
assert_build_ok healed
assert_eq "$(bep_executed healed)" 0 "healed: actions executed locally"
