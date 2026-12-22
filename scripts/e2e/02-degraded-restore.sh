#!/usr/bin/env bash
# Scenario 2: a restore whose manifest lists packs the service no longer has. Bazel must never see
# an action-cache hit followed by a CAS 404 (that is what trips the remote circuit breaker), the
# build must still be correct, and the next flush must heal the cache. Needs PR #21.
. "$(dirname "$0")/lib.sh"
needs_pr21
e2e_init 02-degraded-restore
PACKS=('max_pack_bytes = "1 MiB"') # one pack per medium blob, so there are packs to lose

proxy_start a 19090 "${PACKS[@]}"
bazel_run cold a
assert_build_ok cold
proxy_flush a
assert_eq "$FLUSH_CODE" 200 "flush HTTP status"
total_packs=$(fake_count -pack-)
assert_ge "$total_packs" 8 "packs published"
proxy_stop a

# Lose the 300 MiB pack and two of the 3 MiB packs, as a cache pruner or eviction would.
fake entries | jq -r '[.[]|select(.key|contains("-pack-"))]|sort_by(-.size)|(.[0], (.[]|select(.size>3000000 and .size<4000000))) |.key' | head -3 | while read -r key; do
  fake "entries?key=$key" -X DELETE >/dev/null
done
assert_eq "$(fake_count -pack-)" $((total_packs - 3)) "packs left after deleting three"

proxy_start b 19090 "${PACKS[@]}"
log "restore stats: $(proxy_stats b | jq -c '{restore_packs,restore_blobs,restore_packs_dropped,restore_degraded}')"
bazel_run degraded b
assert_build_ok degraded
summarize degraded b
assert_eq "$(pstat b '.cas_get.miss')" 0 "CAS misses (no action-cache hit may be followed by a CAS 404)"
assert_ge "$(pstat b '.dangling_ac_dropped')" 1 "action results withheld as dangling"
assert_ge "$(bep_executed degraded)" 1 "actions re-executed because their outputs were lost"
assert_le "$(bep_executed degraded)" 40 "actions re-executed (the rest stay cached)"
assert_ge "$(bep_hits degraded)" 190 "remote cache hits despite the lost packs"
assert_no_breaker degraded
assert_same_blobs cold degraded

# The re-executed outputs are written back; the next flush must repair the chain.
proxy_flush b
assert_eq "$FLUSH_CODE" 200 "healing flush HTTP status"
proxy_stop b
proxy_start c 19090 "${PACKS[@]}"
bazel_run healed c
assert_build_ok healed
assert_eq "$(bep_executed healed)" 0 "healed: actions executed locally"
assert_eq "$(pstat c '.cas_get.miss')" 0 "healed: CAS misses"
assert_eq "$(pstat c '.dangling_ac_dropped')" 0 "healed: dangling results"
assert_no_breaker healed
