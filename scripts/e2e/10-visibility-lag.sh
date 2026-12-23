#!/usr/bin/env bash
# Scenario 10: the service serves a just-finalized pack only after several lookups (its read side
# lags its write side). The flush must wait that out (10a), and when a pack stays invisible for the
# whole wait it must save it again under a fresh key instead of dropping it (10b). No Bazel needed.
. "$(dirname "$0")/lib.sh"
e2e_init 10-visibility-lag

put_blobs() { # proxy: three random 64 KiB blobs; hashes land in $hashes
  hashes=()
  local i h
  for i in 1 2 3; do
    head -c 65536 /dev/urandom >"$work/blob"
    h=$(sha256sum "$work/blob" | cut -d' ' -f1)
    curl -fsS -o /dev/null -T "$work/blob" "$(proxy_url "$1")/cache/cas/$h"
    hashes+=("$h")
  done
}
restored_blobs() { # served by a fresh read-only proxy restoring what the service holds now
  RUN_ID=90 UPLOAD=false proxy_start r 19190
  local n=0 h
  for h in "${hashes[@]}"; do
    [[ $(curl -s -o /dev/null -w '%{http_code}' "$(proxy_url r)/cache/cas/$h") == 200 ]] && n=$((n + 1))
  done
  proxy_stop r
  echo "$n"
}

# 10a: six misses outlast the old five-probe window; the wait covers them with no second save.
fake_reset; fake_faults '{}'
proxy_start a 19090
put_blobs a
fake_faults '{"matching":"-pack-","lookup_lag":6}'
proxy_flush a
assert_eq "$FLUSH_CODE" 200 "flush through a lagging service: HTTP status"
assert_eq "$(jq -r '.packs_failed // 0' <<<"$FLUSH_JSON")" 0 "packs_failed"
assert_eq "$(jq -r '.partial // false' <<<"$FLUSH_JSON")" false "flush is not partial"
assert_eq "$(fake_counter lookup_lagged)" 6 "lookups the service answered with a miss"
assert_eq "$(fake_keys | grep -c -- '-pack-.*-r$' || true)" 0 "packs saved a second time"
proxy_stop a
assert_eq "$(restored_blobs)" 3 "10a: blobs served after the lagging flush"

# 10b: eight misses use up the whole wait of the first save: the pack is saved again and published.
fake_reset; fake_faults '{}'
proxy_start b 19090
put_blobs b
fake_faults '{"matching":"-pack-","lookup_lag":8}'
proxy_flush b
assert_eq "$FLUSH_CODE" 200 "flush after a full-window lag: HTTP status"
assert_eq "$(jq -r '.packs_failed // 0' <<<"$FLUSH_JSON")" 0 "packs_failed"
assert_eq "$(jq -r '.partial // false' <<<"$FLUSH_JSON")" false "flush is not partial"
assert_eq "$(fake_keys | grep -c -- '-pack-.*-r$' || true)" 1 "packs saved a second time"
proxy_stop b
# The manifest must name the re-saved pack: with the abandoned first entry gone, blobs still restore.
first=$(fake_keys | grep -- '-pack-' | grep -v -- '-r$')
curl -fsS -X DELETE "http://$FAKE_ADDR/_fake/entries?key=$first" >/dev/null
assert_eq "$(fake_keys | grep -c -- '-pack-.*-r$' || true)" 1 "the re-saved pack is still stored"
assert_eq "$(restored_blobs)" 3 "10b: blobs served after the re-saved flush"
