#!/usr/bin/env bash
# Scenario 1: cold build, flush, a new proxy process with an empty local store restores, and the
# rebuild is answered entirely by the cache, with --remote_download_toplevel and _minimal.
# Covers outputs above the 32 MiB upload block size (40 MiB) and above max_pack_bytes (300 MiB).
. "$(dirname "$0")/lib.sh"
e2e_init 01-cold-warm
PACKS=('max_pack_bytes = "64 MiB"')

proxy_start a 19090 "${PACKS[@]}"
bazel_run cold a
assert_build_ok cold
assert_eq "$(bep_hits cold)" 0 "cold build remote hits"
executed=$(bep_executed cold)
assert_ge "$executed" 190 "cold build executed actions"
assert_eq "$(pstat a '.ac_get.hit')" 0 "cold build AC hits"
assert_ge "$(pstat a '.cas_puts')" 150 "CAS blobs written by the cold build"

proxy_flush a
assert_eq "$FLUSH_CODE" 200 "flush HTTP status"
packs=$(jq -r '.packs_uploaded' <<<"$FLUSH_JSON")
assert_ge "$packs" 2 "packs uploaded (the 300 MiB output has a pack of its own; the 40 MiB one shares or not, depending on write order)"
assert_eq "$(fake_count -pack-)" "$packs" "pack entries in the fake service"
assert_eq "$(fake_count -manifest-)" 1 "manifest entries in the fake service"
assert_ge "$(fake entries | jq '[.[].size]|max')" 314572800 "largest published entry (bytes)"
proxy_stop a

restore_check() { # proxy-name
  assert_eq "$(pstat "$1" '.restore_packs')" "$packs" "$1: packs restored"
  assert_eq "$(pstat "$1" '.restore_degraded')" 0 "$1: restore degraded"
  assert_ge "$(pstat "$1" '.restore_blobs')" 150 "$1: blobs restored"
}
warm_check() { # label proxy-name
  assert_build_ok "$1"
  assert_eq "$(bep_executed "$1")" 0 "$1: actions executed locally"
  assert_ge "$(bep_hits "$1")" "$executed" "$1: remote cache hits (every action the cold build ran)"
  assert_eq "$(pstat "$2" '.ac_get.miss')" 0 "$2: AC misses"
  assert_eq "$(pstat "$2" '.cas_get.miss')" 0 "$2: CAS misses"
  assert_no_breaker "$1"
}

# A different process with an empty local store: everything must come back from the service.
proxy_start b 19090 "${PACKS[@]}"
restore_check b
bazel_run warm_toplevel b
warm_check warm_toplevel b
assert_same_blobs cold warm_toplevel
proxy_stop b

proxy_start c 19090 "${PACKS[@]}"
restore_check c
bazel_run warm_minimal c --remote_download_minimal
warm_check warm_minimal c
creates=$(fake_counter create)
proxy_stop c # a shutdown flush would publish here
assert_eq "$(fake_count -manifest-)" 1 "manifests after the warm runs and their shutdown flushes"
assert_eq "$(fake_count -pack-)" "$packs" "packs after the warm runs and their shutdown flushes"
assert_eq "$(fake_counter create)" "$creates" "CreateCacheEntry calls during the shutdown flush"
