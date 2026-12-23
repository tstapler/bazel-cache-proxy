#!/usr/bin/env bash
# Scenario 15: opening after a restore drops CAS blobs that no action result reaches (mark and sweep),
# keeps everything an action result reaches (output file, stdout, output tree file) and anything
# written this run whose action result may still be on its way; the rewrite leaves swept blobs out. No Bazel needed.
. "$(dirname "$0")/lib.sh"
e2e_init 15-sweep-unreachable
BLOB=200000
PACK='max_pack_bytes = "4 MiB"'

put_blob() { # <proxy> -> sets H (hash) of 200 kB of random data
  head -c "$BLOB" /dev/urandom >"$work/blob"
  H=$(sha256sum "$work/blob" | cut -d' ' -f1)
  curl -fsS -o /dev/null -T "$work/blob" "$(proxy_url "$1")/cache/cas/$H"
}
status() { curl -s -o /dev/null -w '%{http_code}' "$(proxy_url "$1")/cache/$2/$3"; }
put_action() { # <proxy> <n> <out-hash> <stdout-hash>: sets AC
  AC=$(printf 'act-%s' "$2" | sha256sum | cut -d' ' -f1)
  python3 -I - "$3" "$4" "$BLOB" >"$work/ac.bin" <<'PY'
import sys
out, log, n = sys.argv[1], sys.argv[2], int(sys.argv[3])
def v(x):
    b = bytearray()
    while x > 127:
        b.append(x & 127 | 128); x >>= 7
    b.append(x); return bytes(b)
def f(tag, b): return bytes([tag << 3 | 2]) + v(len(b)) + b
def digest(h): return f(1, h.encode()) + bytes([2 << 3]) + v(n)
sys.stdout.buffer.write(f(2, f(1, b"o") + f(2, digest(out))) + f(6, digest(log)))
PY
  curl -fsS -o /dev/null -T "$work/ac.bin" "$(proxy_url "$1")/cache/ac/$AC"
}

fake_reset; fake_faults '{}'
KEPT=(); ORPHANS=()
# max_packs = 2 (one blob pack, one action-result pack): any second run must rewrite the cache.
MAX_PACKS=2 RUN_ID=1 proxy_start a 19090 "$PACK"
for n in 1 2 3 4 5; do
  put_blob a; out=$H; put_blob a; log=$H
  put_action a "$n" "$out" "$log"
  KEPT+=("$out" "$log")
done
for n in 1 2 3 4 5 6; do put_blob a; ORPHANS+=("$H"); done
proxy_flush a
assert_eq "$FLUSH_CODE" 200 "run 1 flush: HTTP status"
assert_eq "$(jq -r '.blobs_swept // 0' <<<"$FLUSH_JSON")" 0 "run 1 swept nothing (every blob is new)"
proxy_stop a

MAX_PACKS=2 RUN_ID=2 proxy_start b 19090 "$PACK"
put_blob b; out=$H; put_blob b; log=$H
put_action b 6 "$out" "$log"
KEPT+=("$out" "$log")
put_blob b; FRESH=$H # uploaded, its action result not yet
proxy_flush b
assert_eq "$FLUSH_CODE" 200 "run 2 flush: HTTP status"
assert_eq "$(jq -r '.compacted' <<<"$FLUSH_JSON")" true "run 2 rewrote the cache"
assert_eq "$(jq -r '.blobs_swept' <<<"$FLUSH_JSON")" "${#ORPHANS[@]}" "run 2 blobs_swept"
proxy_stop b

RUN_ID=3 UPLOAD=false proxy_start c 19090 "$PACK"
gone=0 lost=0
for h in "${ORPHANS[@]}"; do [[ $(status c cas "$h") == 404 ]] && gone=$((gone + 1)); done
for h in "${KEPT[@]}"; do [[ $(status c cas "$h") == 200 ]] || lost=$((lost + 1)); done
assert_eq "$gone" "${#ORPHANS[@]}" "unreachable blobs gone after a restore"
assert_eq "$lost" 0 "blobs an action result reaches that were lost"
assert_eq "$(status c cas "$FRESH")" 200 "blob written in the sweeping run, no action result yet"
proxy_stop c
