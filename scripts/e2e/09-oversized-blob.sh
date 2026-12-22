#!/usr/bin/env bash
# Scenario 9 (KNOWN FAILURE, tstapler/bazel-cache-proxy#23): one blob larger than max_local_bytes
# must not evict every other entry. The correct behaviour is either to reject the oversized blob
# or to admit it without emptying the store; either way the small entries written before it must
# still be served. Today the store ends up empty. This script passes (as an expected failure)
# while the bug exists and FAILS once it is fixed, so that the marker below gets removed:
# set KNOWN_FAILURE=0 to enforce the correct behaviour (the fix PR should do that).
KNOWN_FAILURE=${KNOWN_FAILURE:-1}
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

survivors=$(served)
if [[ $survivors -ge 10 ]]; then
  [[ $KNOWN_FAILURE == 1 ]] && fail "XPASS: the oversized-blob bug is fixed; set KNOWN_FAILURE=0 (remove the marker) in $0"
  pass "the ten small blobs survived the oversized PUT (HTTP $code)"
elif [[ $KNOWN_FAILURE == 1 ]]; then
  echo "XFAIL [$SCENARIO]: only $survivors/10 small blobs survived a 150 MiB PUT (tstapler/bazel-cache-proxy#23)" >&2
  echo "- 09-oversized-blob: expected failure ($survivors/10 survived), see #23" >>"${GITHUB_STEP_SUMMARY:-/dev/null}"
else
  fail "only $survivors of 10 small blobs survived a PUT larger than max_local_bytes"
fi
