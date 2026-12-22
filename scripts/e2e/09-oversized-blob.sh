#!/usr/bin/env bash
# Scenario 9 (tstapler/bazel-cache-proxy#23): one blob larger than max_local_bytes must be
# rejected (HTTP 413) without evicting any other entry; the small blobs written before it must
# still be served, and a blob that does fit afterwards is still accepted.
. "$(dirname "$0")/lib.sh"
e2e_init 09-oversized-blob
proxy_start a 19090 'max_local_bytes = "100 MiB"' 'max_pack_bytes = "64 MiB"'

hashes=()
for i in $(seq 1 10); do
  head -c $((1024 * 1024)) /dev/urandom >"$work/blob"
  h=$(sha256sum "$work/blob" | cut -d' ' -f1)
  curl -fsS -o /dev/null -T "$work/blob" "$(proxy_url a)/cache/cas/$h"
  hashes+=("$h")
done
served() { local n=0 h; for h in "${hashes[@]}"; do
  [[ $(curl -s -o /dev/null -w '%{http_code}' "$(proxy_url a)/cache/cas/$h") == 200 ]] && n=$((n + 1)); done; echo "$n"; }
assert_eq "$(served)" 10 "control: ten 1 MiB blobs are served before the oversized one"

head -c $((150 * 1024 * 1024)) /dev/urandom >"$work/big"
big=$(sha256sum "$work/big" | cut -d' ' -f1)
code=$(curl -s -o /dev/null -w '%{http_code}' -T "$work/big" "$(proxy_url a)/cache/cas/$big")
rm -f "$work/big"
log "PUT of a 150 MiB blob into a 100 MiB store: HTTP $code; small blobs still served: $(served)/10"

assert_eq "$code" 413 "an oversized PUT is rejected with 413 (not retriable)"
assert_eq "$(served)" 10 "the ten small blobs survived the oversized PUT"
head -c $((1024 * 1024)) /dev/urandom >"$work/blob"
h=$(sha256sum "$work/blob" | cut -d' ' -f1)
assert_eq "$(curl -s -o /dev/null -w '%{http_code}' -T "$work/blob" "$(proxy_url a)/cache/cas/$h")" 200 \
  "a blob that fits is still accepted after the rejection"
