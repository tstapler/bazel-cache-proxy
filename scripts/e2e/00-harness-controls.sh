#!/usr/bin/env bash
# Scenario 0: negative controls for the harness itself. Each assertion helper the other scenarios
# lean on (circuit-breaker grep, failing-test detection, hit and executed counts, hash comparison,
# numeric guards) is shown to FAIL on input where the property is false, so a green scenario
# cannot be a vacuous pass. Uses a refused cache address with a failing test, then a proxy frozen mid-build.
. "$(dirname "$0")/lib.sh"
e2e_init 00-harness-controls
expect_fail() { # assertion... : must fail
  if ( "$@" ) >/dev/null 2>&1; then fail "control: '$*' passed but must fail"; fi
  pass "control: '$*' fails as it must"
}

cat >>"$ws/BUILD.bazel" <<'BUILD'
sh_test(name = "always_fails", srcs = ["fail.sh"], size = "small")
BUILD
printf '#!/bin/sh\nexit 1\n' >"$ws/fail.sh"; chmod +x "$ws/fail.sh"
PROXY_HTTP[dead]=1 # nothing listens on port 1: every cache call is refused
bazel_run refused dead
assert_eq "$BZ_RC" 3 "build with a failing test exits with Bazel's test-failure code"
assert_eq "$(bep_failed_tests refused)" 1 "failing tests counted in the BEP"
assert_eq "$(bep_hits refused)" 0 "remote hits with a refused cache"
assert_ge "$(bep_executed refused)" 190 "actions executed locally with a refused cache"

expect_fail assert_build_ok refused                  # exit code and failing-test checks
expect_fail assert_no_breaker refused                # Bazel's real breaker message is matched
expect_fail assert_ge "$(bep_hits refused)" 100 "hits"   # a cold build does not hit
expect_fail assert_eq "$(bep_executed refused)" 0 "executed"
echo "aaa  blob_40m.bin" >"$work/sha-x.txt"; echo "bbb  blob_40m.bin" >"$work/sha-y.txt"
expect_fail assert_same_blobs x y                    # differing outputs are noticed
: >"$work/sha-z.txt"
expect_fail assert_same_blobs z z                    # no hashes recorded is an error, not a pass
expect_fail assert_le "" 40 "empty input"            # numeric guard
expect_fail assert_ge "null" 0 "null input"
assert_eq "$(fake_count -pack-)" 0 "fake service count on an empty service"
expect_fail assert_ge "$(fake_count -pack-)" 1 "packs"

# A publishing build notices a result that never reached the proxy, and outlasts a proxy that
# stalls for longer than the CI flags' timeout and retry.
proxy_start p 19090
expect_fail bazel_publish unpublished p --noremote_upload_local_results
rm "$ws/fail.sh"; sed -i '/always_fails/d' "$ws/BUILD.bazel"
(
  for _ in {1..1200}; do [[ $(pstat p .ac_puts) -ge 40 ]] && break; sleep 0.1; done
  pstat p .ac_puts >"$work/frozen-at"
  kill -STOP "${PROXY_PID[p]}"; sleep 8; kill -CONT "${PROXY_PID[p]}"
) 9>&- & # must not outlive a failed run while holding the scenario lock
stall=$!
bazel_publish stalled p
wait "$stall"
assert_build_ok stalled
assert_ge "$(cat "$work/frozen-at")" 40 "results stored when the proxy froze"
assert_le "$(cat "$work/frozen-at")" "$(($(bep_executed stalled) - 1))" "results stored when the proxy froze"
