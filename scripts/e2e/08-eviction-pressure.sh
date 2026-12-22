#!/usr/bin/env bash
# Scenario 8: the local store (max_local_bytes) is smaller than the working set. Builds must stay
# correct (with the documented eviction-retry flag), the cache must keep serving, and the disk accounting must neither
# undercount (the store outgrows its limit) nor overcount (it evicts far below the limit).
# The proxy exposes no tracked-size counter, so accounting is checked against the disk itself.
. "$(dirname "$0")/lib.sh"
e2e_init 08-eviction-pressure
# Just below the ~360 MiB working set and above the largest blob (300 MiB): a blob larger than
# max_local_bytes evicts the whole local store (see docs/how-to/run-e2e-scenarios.md, findings).
LIMIT=$((345 * 1024 * 1024))
PACKS=('max_local_bytes = "345 MiB"' 'max_pack_bytes = "64 MiB"')
EVICT=(--experimental_remote_cache_eviction_retries=5) # the documented mitigation for AC outliving CAS

store_bytes() { du -sb --exclude=.pack-tmp "$work/store-a" | cut -f1; }

proxy_start a 19090 "${PACKS[@]}"
bazel_run cold a "${EVICT[@]}"
assert_build_ok cold
assert_le "$(store_bytes)" $((LIMIT * 106 / 100)) "store bytes after a cold build (limit $LIMIT)"

bazel_run again a "${EVICT[@]}"
assert_build_ok again
assert_same_blobs cold again
total=$(( $(bep_hits again) + $(bep_executed again) ))
# A plain LRU under a cyclic scan larger than the store keeps few entries by design, so the hit
# rate is reported, not floored: what must hold is correctness and that the cache keeps serving.
assert_ge "$(bep_hits again)" 1 "again: the cache still serves hits although the working set exceeds the store"
summarize again a
log "hit rate under eviction: $(bep_hits again)/$total; CAS misses $(pstat a '.cas_get.miss')"
# A result's outputs may be evicted inside the 5 s window in which a "complete" verdict is reused
# (docs/reference/configuration.md), so a few CAS misses are expected; the eviction-retries flag
# recovers. More than a handful would mean results are no longer hidden at all.
assert_le "$(pstat a '.cas_get.miss')" 5 "CAS misses under eviction (evicted outputs must mostly hide their action results)"

# Churn 600 MiB of distinct blobs through the 345 MiB store, checking the disk as it goes.
for i in $(seq 1 60); do
  head -c $((10 * 1024 * 1024)) /dev/urandom >"$work/blob"
  h=$(sha256sum "$work/blob" | cut -d' ' -f1)
  code=$(curl -sS -o /dev/null -w '%{http_code}' -T "$work/blob" "$(proxy_url a)/cache/cas/$h")
  [[ $code == 200 || $code == 201 || $code == 204 ]] || fail "PUT $i returned HTTP $code"
  if (( i % 10 == 0 )); then
    assert_le "$(store_bytes)" $((LIMIT * 106 / 100)) "store bytes after $i churned blobs"
  fi
done
rm -f "$work/blob"
final=$(store_bytes)
assert_ge "$final" $((LIMIT * 60 / 100)) "store bytes after churn (an overcounting tracker would evict far below the limit)"

bazel_run after-churn a "${EVICT[@]}"
assert_build_ok after-churn
assert_same_blobs cold after-churn
assert_le "$(store_bytes)" $((LIMIT * 106 / 100)) "store bytes after the final build"
summarize after-churn a
