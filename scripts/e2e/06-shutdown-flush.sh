#!/usr/bin/env bash
# Scenario 6: SIGTERM while Bazel is still building. The proxy must exit within its
# shutdown_flush_timeout_secs, Bazel must still finish correctly without its cache, and whatever
# reached the service must be a consistent chain: a later run restores it without dropping packs
# and never sees an action result without its outputs.
. "$(dirname "$0")/lib.sh"
e2e_init 06-shutdown-flush
PACKS=('max_pack_bytes = "1 MiB"')
TIMEOUT=40

# 6a: a healthy service. The shutdown flush publishes what the build wrote so far.
TOP_TOML="shutdown_flush_timeout_secs = $TIMEOUT" proxy_start a 19090 "${PACKS[@]}"
( bazel_run midbuild a ) &
bz=$!
for _ in $(seq 300); do
  [[ $(pstat a '.cas_puts' 2>/dev/null || echo 0) -ge 100 ]] && break
  sleep 0.1
done
assert_ge "$(pstat a '.cas_puts')" 100 "blobs written before SIGTERM"
[[ ! -e $work/rc-midbuild ]] || fail "the build finished before SIGTERM; the scenario did not interrupt it"
proxy_stop a
wait "$bz" || true
BZ_RC=$(cat "$work/rc-midbuild")
assert_eq "$BZ_RC" 0 "bazel exit code when the cache disappeared mid-build"
assert_eq "$(bep_failed_tests midbuild)" 0 "failing tests when the cache disappeared mid-build"
assert_le "$STOP_SECS" "$((TIMEOUT + 5))" "seconds from SIGTERM to exit (timeout $TIMEOUT)"
grep -q "flushed cache on shutdown" "$work/proxy-a.log" || fail "no shutdown flush in the proxy log"
pass "proxy logged its shutdown flush"
published=$(fake_count -manifest-)
assert_eq "$published" 1 "manifests published by the shutdown flush"

proxy_start b 19090 "${PACKS[@]}"
assert_eq "$(pstat b '.restore_degraded')" 0 "restore after the mid-build shutdown: degraded"
assert_eq "$(pstat b '.restore_packs_dropped')" 0 "restore after the mid-build shutdown: packs dropped"
bazel_run after-6a b
assert_build_ok after-6a
assert_eq "$(pstat b '.cas_get.miss')" 0 "after-6a: CAS misses"
assert_ge "$(bep_hits after-6a)" 1 "after-6a: remote hits from the partial chain"
summarize after-6a b
proxy_stop b

# 6b: the service is so slow that the shutdown flush cannot finish inside the timeout.
fake_reset
TOP_TOML="shutdown_flush_timeout_secs = 35" proxy_start d 19090 "${PACKS[@]}"
bazel_run slow-build d
assert_build_ok slow-build
fake_faults '{"latency_ms":15000}'
proxy_stop d
assert_le "$STOP_SECS" 45 "seconds from SIGTERM to exit with a stalled service (timeout 35)"
assert_ge "$STOP_SECS" 5 "the proxy really waited on the stalled service"
grep -q "flush on shutdown failed" "$work/proxy-d.log" || fail "the stalled shutdown flush was not reported as failed"
pass "stalled shutdown flush reported as failed"
fake_faults '{}'
log "published after the stalled shutdown: $(fake_keys | tr '\n' ' ')"
RUN_ID=5 proxy_start e 19090 "${PACKS[@]}"
assert_eq "$(pstat e '.restore_packs_dropped')" 0 "restore after the stalled shutdown: packs dropped"
bazel_run after-6b e
assert_build_ok after-6b
assert_eq "$(pstat e '.cas_get.miss')" 0 "after-6b: CAS misses (whatever was published is consistent)"
