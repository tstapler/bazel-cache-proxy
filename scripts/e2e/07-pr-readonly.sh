#!/usr/bin/env bash
# Scenario 7: a pull-request run reads main's cache but must not write: no proxy upload to the
# service, yet Bazel gets every action it did not change from the cache. Checked for both ways of
# turning uploads off (config `upload = false` and BAZEL_CACHE_PROXY_UPLOAD=false).
. "$(dirname "$0")/lib.sh"
e2e_init 07-pr-readonly
PACKS=('max_pack_bytes = "1 MiB"')

RUN_ID=1 proxy_start main 19090 "${PACKS[@]}"
bazel_run main main
assert_build_ok main
proxy_flush main
assert_eq "$FLUSH_CODE" 200 "main flush HTTP status"
proxy_stop main
baseline=$(fake_keys | sort)
creates=$(fake_counter create)
total=$(bep_executed main)

pr_run() { # label salt  (proxy "pr" must already be running)
  set_salt "$2"
  bazel_run "$1" pr
  assert_build_ok "$1"
  assert_eq "$(bep_executed "$1")" 11 "$1: only the changed actions ran"
  assert_ge "$(bep_hits "$1")" $((total - 11)) "$1: remote hits for everything unchanged"
  assert_eq "$(pstat pr '.cas_get.miss')" 0 "$1: CAS misses"
  assert_no_breaker "$1"
  summarize "$1" pr
  proxy_flush pr
  assert_eq "$FLUSH_CODE" 200 "$1: flush HTTP status"
  [[ $(jq -r '.skipped_reason' <<<"$FLUSH_JSON") != null ]] || fail "$1: flush did not say why it skipped: $FLUSH_JSON"
  pass "$1: flush reports skipped_reason: $(jq -r '.skipped_reason' <<<"$FLUSH_JSON")"
  assert_eq "$(jq -r '.packs_uploaded' <<<"$FLUSH_JSON")" 0 "$1: packs uploaded"
  proxy_stop pr
  assert_eq "$(fake_keys | sort)" "$baseline" "$1: entries in the service after the PR run"
  assert_eq "$(fake_counter create)" "$creates" "$1: CreateCacheEntry calls after the PR run"
}

RUN_ID=2 UPLOAD=false proxy_start pr 19090 "${PACKS[@]}"
pr_run pr-config salt-pr-1
RUN_ID=3 BAZEL_CACHE_PROXY_UPLOAD=false proxy_start pr 19090 "${PACKS[@]}"
pr_run pr-env salt-pr-2

# Main's next run still starts from main's chain, untouched by the PRs.
RUN_ID=4 proxy_start main2 19090 "${PACKS[@]}"
set_salt salt-0
bazel_run main-again main2
assert_build_ok main-again
assert_eq "$(bep_executed main-again)" 0 "main after the PR runs: actions executed locally"
