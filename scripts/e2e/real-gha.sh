#!/usr/bin/env bash
# The same cold/warm round trip as 01-cold-warm.sh, but against the REAL GitHub Actions cache
# (only reachable inside an Actions job that exported ACTIONS_RESULTS_URL / ACTIONS_RUNTIME_TOKEN):
# proves the pack protocol, block uploads of a 300 MiB entry and the restore work on the live
# service with real Bazel. Run "cold" and then "warm" on a fresh runner with the same prefix.
# Usage: scripts/e2e/real-gha.sh <cold|warm> <key-prefix>   (the prefix must be unique per run)
export E2E_REAL_GHA=1
. "$(dirname "$0")/lib.sh"
phase=${1:?cold|warm}
PREFIX=${2:?key prefix}
e2e_init "real-gha-$phase"
[[ -n ${ACTIONS_RESULTS_URL:-} && -n ${ACTIONS_RUNTIME_TOKEN:-} ]] || fail "ACTIONS_RESULTS_URL / ACTIONS_RUNTIME_TOKEN are not set"
PACKS=('max_pack_bytes = "64 MiB"')

# Same bytes the BUILD file's genrules produce, computed without Bazel.
expected_sha() { # size name
  head -c "$1" /dev/zero | openssl enc -aes-256-ctr -K "$(echo -n "$2" | openssl dgst -sha256 -r | cut -c1-64)" \
    -iv 00000000000000000000000000000000 -nosalt | sha256sum | cut -d' ' -f1
}

proxy_start p 19090 "${PACKS[@]}"
if [[ $phase == cold ]]; then
  bazel_run cold p
  assert_build_ok cold
  assert_eq "$(bep_hits cold)" 0 "cold build remote hits (is the prefix unique?)"
  proxy_flush p
  assert_eq "$FLUSH_CODE" 200 "flush HTTP status"
  assert_ge "$(jq -r '.packs_uploaded' <<<"$FLUSH_JSON")" 3 "packs uploaded to the real service"
  # Size cap: this job shares the repository's 10 GB cache budget with everything else.
  assert_le "$(jq -r '.bytes_uploaded' <<<"$FLUSH_JSON")" $((600 * 1024 * 1024)) "bytes uploaded to the real cache (cap 600 MiB)"
else
  assert_ge "$(pstat p '.restore_packs')" 3 "packs restored from the real service"
  assert_eq "$(pstat p '.restore_degraded')" 0 "restore degraded"
  bazel_run warm p
  assert_build_ok warm
  assert_eq "$(bep_executed warm)" 0 "warm: actions executed locally"
  assert_ge "$(bep_hits warm)" 230 "warm: remote cache hits"
  assert_eq "$(pstat p '.ac_get.miss')" 0 "warm: AC misses"
  assert_eq "$(pstat p '.cas_get.miss')" 0 "warm: CAS misses"
  assert_no_breaker warm
  summarize warm p
  for pair in "41943040 blob-40m blob_40m.bin" "314572800 blob-300m blob_300m.bin"; do
    read -r size name file <<<"$pair"
    got=$(grep -F " $file" "$work/sha-warm.txt" | cut -d' ' -f1)
    assert_eq "$got" "$(expected_sha "$size" "$name")" "sha256 of $file restored through the real cache"
  done
fi
proxy_stop p
