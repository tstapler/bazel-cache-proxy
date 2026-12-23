#!/usr/bin/env bash
# Scenario 11: a flush that must rewrite the whole cache (the chain would pass max_packs) loses one
# pack of the rewrite. The old chain must stay whole: no blob and no action result it held may be
# dropped to make room for the incomplete rewrite (stapler-squad's hit rate collapsed this way).
# No Bazel needed.
. "$(dirname "$0")/lib.sh"
e2e_init 11-incomplete-rewrite
export MAX_PACKS=6
TUNE=('max_pack_bytes = "1 MiB"')

# put_with_ac <proxy> <label> <count> <bytes>: <count> random blobs, each named by an action result.
put_with_ac() {
  local i h ac
  for i in $(seq 1 "$3"); do
    head -c "$4" /dev/urandom >"$work/blob"
    h=$(sha256sum "$work/blob" | cut -d' ' -f1)
    curl -fsS -o /dev/null -T "$work/blob" "$(proxy_url "$1")/cache/cas/$h"
    ac=$(printf '%s-%s' "$2" "$i" | sha256sum | cut -d' ' -f1)
    python3 -I - "$h" "$4" >"$work/ac.bin" <<'PY'
import sys
h, n = sys.argv[1].encode(), int(sys.argv[2])
def v(x):
    out = bytearray()
    while x > 127:
        out.append(x & 127 | 128); x >>= 7
    out.append(x); return bytes(out)
def f(tag, b): return bytes([tag << 3 | 2]) + v(len(b)) + b
digest = f(1, h) + bytes([2 << 3]) + v(n)
sys.stdout.buffer.write(f(2, f(1, b"o") + f(2, digest)))
PY
    curl -fsS -o /dev/null -T "$work/ac.bin" "$(proxy_url "$1")/cache/ac/$ac"
    BLOBS+=("$h"); ACS+=("$ac")
  done
}
served() { # <proxy> <kind> <hash...>: how many answer 200
  local n=0 p=$1 k=$2 h; shift 2
  for h in "$@"; do
    [[ $(curl -s -o /dev/null -w '%{http_code}' "$(proxy_url "$p")/cache/$k/$h") == 200 ]] && n=$((n + 1))
  done
  echo "$n"
}

BLOBS=(); ACS=()
fake_reset; fake_faults '{}'
# Four runs, each publishing one half-full pack, leave a chain of four small packs.
for r in 1 2 3 4; do
  RUN_ID=$r proxy_start a 19090 "${TUNE[@]}"
  put_with_ac a "r$r" 1 450000
  proxy_flush a
  assert_eq "$FLUSH_CODE" 200 "run $r flush: HTTP status"
  proxy_stop a
done
old_blobs=("${BLOBS[@]}"); old_acs=("${ACS[@]}")
assert_eq "$(fake_count -pack-)" 4 "packs in the chain before the rewrite"

# Run 5 adds three packs (4 + 3 > max_packs), so the flush rewrites everything into five packs;
# the pack holding the two oldest blobs is lost, and the old packs that alone hold them would be
# the ones dropped to make room.
RUN_ID=5 proxy_start b 19090 "${TUNE[@]}"
put_with_ac b r5 3 600000
fake_faults '{"matching":"-f1-4","create_decline":-1}'
proxy_flush b
assert_eq "$FLUSH_CODE" 200 "run 5 flush: HTTP status"
assert_eq "$(jq -r '.partial' <<<"$FLUSH_JSON")" true "run 5 flush is partial"
# Skip the shutdown flush: it would rewrite again and heal the chain before it is inspected.
kill -9 "${PROXY_PID[b]}"; wait "${PROXY_PID[b]}" 2>/dev/null || true; unset 'PROXY_PID[b]'
fake_faults '{}'

RUN_ID=90 UPLOAD=false proxy_start r 19190 "${TUNE[@]}"
assert_eq "$(served r cas "${old_blobs[@]}")" 4 "blobs of runs 1-4 still served after the incomplete rewrite"
assert_eq "$(served r ac "${old_acs[@]}")" 4 "action results of runs 1-4 still served"
proxy_stop r
