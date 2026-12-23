#!/usr/bin/env bash
# Scenario 12: every pack is served only 4 s after it was finalized (`visible_after_ms`), and a flush
# uploads eight packs in well under that. Verifying each pack right after its own save spent the
# shared wait on the first few; verifying after all saves lets later packs ride on earlier waits.
# No Bazel needed.
. "$(dirname "$0")/lib.sh"
e2e_init 12-staggered-visibility
fake_reset; fake_faults '{}'
MAX_PACKS=20 proxy_start a 19090 'max_pack_bytes = "1 MiB"'
hashes=()
for i in $(seq 1 8); do
  head -c 900000 /dev/urandom >"$work/blob"
  h=$(sha256sum "$work/blob" | cut -d' ' -f1)
  curl -fsS -o /dev/null -T "$work/blob" "$(proxy_url a)/cache/cas/$h"
  hashes+=("$h")
done
fake_faults '{"matching":"-pack-","visible_after_ms":4000}'
proxy_flush a
assert_eq "$FLUSH_CODE" 200 "flush: HTTP status"
assert_eq "$(jq -r '.packs_failed // 0' <<<"$FLUSH_JSON")" 0 "packs_failed"
assert_eq "$(jq -r '.partial // false' <<<"$FLUSH_JSON")" false "flush is not partial"
assert_eq "$(jq -r '.packs_uploaded' <<<"$FLUSH_JSON")" 8 "packs_uploaded"
assert_ge "$(fake_counter lookup_lagged)" 1 "lookups the service answered with a miss"
proxy_stop a
fake_faults '{}'
RUN_ID=90 UPLOAD=false MAX_PACKS=20 proxy_start r 19190 'max_pack_bytes = "1 MiB"'
n=0
for h in "${hashes[@]}"; do
  [[ $(curl -s -o /dev/null -w '%{http_code}' "$(proxy_url r)/cache/cas/$h") == 200 ]] && n=$((n + 1))
done
proxy_stop r
assert_eq "$n" 8 "blobs served after the flush"
