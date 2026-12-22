#!/usr/bin/env bash
# Scenario 3: the cache service rejects uploads (declined creates, a storage quota). /admin/flush
# must report it (503 when nothing could be published, 200 + partial otherwise), must never publish
# an action result without its outputs, and a later flush must converge.
. "$(dirname "$0")/lib.sh"
e2e_init 03-flush-under-failure
PACKS=('max_pack_bytes = "1 MiB"')

# Fresh proxy + cold build against an empty service; leaves proxy "$1" holding unpublished blobs.
cold_unpublished() {
  fake_reset; fake_faults '{}'
  proxy_start "$1" 19090 "${PACKS[@]}"
  bazel_run "cold-$1" "$1"
  assert_build_ok "cold-$1"
}
# A restore of whatever the service holds now, then a build that must stay correct.
restore_and_build() { # label
  RUN_ID=90 UPLOAD=false proxy_start r 19190 "${PACKS[@]}" # read-only: must not publish for the proxy under test
  bazel_run "$1" r
  assert_build_ok "$1"
  assert_eq "$(pstat r '.cas_get.miss')" 0 "$1: CAS misses (no result published without its outputs)"
  assert_no_breaker "$1"
  summarize "$1" r
  proxy_stop r
}

# 3a: every pack create is declined: nothing publishable.
cold_unpublished a
fake_faults '{"matching":"-pack-","create_decline":-1}'
proxy_flush a
assert_eq "$FLUSH_CODE" 503 "flush with every pack declined: HTTP status"
assert_eq "$(fake_count -manifest-)" 0 "manifests published when no pack could be"
fake_keys | sed "s/^/  published: /" >&2
assert_eq "$(fake_count -pack-)" 0 "packs published when every create was declined"
assert_ge "$(fake_counter create_declined)" 1 "creates the service declined"
fake_faults '{}'
proxy_flush a
assert_eq "$FLUSH_CODE" 200 "second flush (service healthy again): HTTP status"
assert_eq "$(jq -r '.partial // false' <<<"$FLUSH_JSON")" false "second flush is not partial"
proxy_stop a
restore_and_build converged-after-total-failure
assert_eq "$(bep_executed converged-after-total-failure)" 0 "converged: actions executed locally"

# 3b: two packs are declined on all three of their attempts (a create is retried under fresh keys): a partial flush.
cold_unpublished b
fake_faults '{"matching":"-pack-","create_decline":6}'
proxy_flush b
assert_eq "$FLUSH_CODE" 200 "partial flush: HTTP status"
assert_eq "$(jq -r '.partial' <<<"$FLUSH_JSON")" true "partial flag"
assert_ge "$(jq -r '.packs_failed' <<<"$FLUSH_JSON")" 1 "packs_failed"
assert_ge "$(jq -r '.blobs_pending' <<<"$FLUSH_JSON")" 1 "blobs_pending"
restore_and_build after-partial-flush # some results are missing, none is dangling
fake_faults '{}'
proxy_flush b
assert_eq "$FLUSH_CODE" 200 "converging flush: HTTP status"
assert_eq "$(jq -r '.blobs_pending // 0' <<<"$FLUSH_JSON")" 0 "blobs_pending after the converging flush"
proxy_stop b
restore_and_build converged-after-partial
assert_eq "$(bep_executed converged-after-partial)" 0 "converged: actions executed locally"

# 3c: the repository quota runs out part-way through the upload.
cold_unpublished c
fake_faults '{"quota_bytes":52428800}'
proxy_flush c
log "quota flush: HTTP $FLUSH_CODE"
# Which status is right depends on whether the manifest itself was declined: 200 (partial) when it
# was published, a 5xx when it was not. Either way the service must hold a consistent chain.
[[ $FLUSH_CODE == 200 || $FLUSH_CODE -ge 500 ]] || fail "quota flush answered HTTP $FLUSH_CODE"
restore_and_build after-quota-decline
fake_faults '{}'
proxy_flush c
assert_eq "$FLUSH_CODE" 200 "flush after the quota was lifted: HTTP status"
proxy_stop c
restore_and_build converged-after-quota
assert_eq "$(bep_executed converged-after-quota)" 0 "converged: actions executed locally"

# 3d: rate limiting (HTTP 429 on the Twirp API). A short burst is absorbed by the client's retries.
cold_unpublished d
fake_faults '{"twirp_fail":2,"twirp_status":429}'
proxy_flush d
assert_eq "$FLUSH_CODE" 200 "flush through a 429 burst: HTTP status"
assert_eq "$(jq -r '.partial // false' <<<"$FLUSH_JSON")" false "flush through a 429 burst is not partial"
proxy_stop d
restore_and_build converged-after-429-burst
assert_eq "$(bep_executed converged-after-429-burst)" 0 "converged: actions executed locally"

# 3e: sustained 429 on every pack call: an error, no manifest, and the next flush converges.
cold_unpublished e
fake_faults '{"matching":"-pack-","twirp_fail":-1,"twirp_status":429}'
proxy_flush e
[[ $FLUSH_CODE -ge 500 ]] || fail "sustained 429 answered HTTP $FLUSH_CODE"
pass "sustained 429: flush answered HTTP $FLUSH_CODE"
assert_eq "$(fake_count -manifest-)" 0 "manifests published while every pack call was rate limited"
fake_faults '{}'
proxy_flush e
assert_eq "$FLUSH_CODE" 200 "flush after the rate limit lifted: HTTP status"
proxy_stop e
restore_and_build converged-after-429
assert_eq "$(bep_executed converged-after-429)" 0 "converged: actions executed locally"
