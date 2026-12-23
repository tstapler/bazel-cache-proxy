#!/usr/bin/env bash
# Scenario 13: the restored cache is larger than max_local_bytes (stapler-squad: 11.6 GB cold set,
# 8 GiB limit, hit rate 0.0 over 14,693 lookups). The store must shrink by whole actions: what is
# kept answers its action results with every output, instead of every result losing outputs.
# No Bazel needed.
. "$(dirname "$0")/lib.sh"
e2e_init 13-restore-over-limit
ACTIONS=40
BLOB=300000 # two blobs per action: 24 MB cold set against a 10 MiB limit

put_action() { # <proxy> <n>: two random blobs named by one action result
  local n=$2 i h ac="" d=""
  for i in 1 2; do
    head -c "$BLOB" /dev/urandom >"$work/blob"
    h=$(sha256sum "$work/blob" | cut -d' ' -f1)
    curl -fsS -o /dev/null -T "$work/blob" "$(proxy_url "$1")/cache/cas/$h"
    d+="$h "
  done
  ac=$(printf 'act-%s' "$n" | sha256sum | cut -d' ' -f1)
  python3 -I - $d "$BLOB" >"$work/ac.bin" <<'PY'
import sys
*hs, n = sys.argv[1:]
n = int(n)
def v(x):
    out = bytearray()
    while x > 127:
        out.append(x & 127 | 128); x >>= 7
    out.append(x); return bytes(out)
def f(tag, b): return bytes([tag << 3 | 2]) + v(len(b)) + b
def digest(h): return f(1, h.encode()) + bytes([2 << 3]) + v(n)
sys.stdout.buffer.write(b"".join(f(2, f(1, b"o") + f(2, digest(h))) for h in hs))
PY
  curl -fsS -o /dev/null -T "$work/ac.bin" "$(proxy_url "$1")/cache/ac/$ac"
  ACS+=("$ac"); OUTS+=("$d")
}

ACS=(); OUTS=()
fake_reset; fake_faults '{}'
RUN_ID=1 proxy_start a 19090 'max_pack_bytes = "4 MiB"'
for n in $(seq 1 "$ACTIONS"); do put_action a "$n"; done
proxy_flush a
assert_eq "$FLUSH_CODE" 200 "run 1 flush: HTTP status"
proxy_stop a

RUN_ID=2 UPLOAD=false proxy_start b 19090 'max_pack_bytes = "4 MiB"' 'max_local_bytes = "10 MiB"'
# Ordinary traffic after the restore must not take the action results first.
head -c 100000 /dev/urandom >"$work/blob"
h=$(sha256sum "$work/blob" | cut -d' ' -f1)
curl -fsS -o /dev/null -T "$work/blob" "$(proxy_url b)/cache/cas/$h"
served=0 broken=0
for i in "${!ACS[@]}"; do
  [[ $(curl -s -o /dev/null -w '%{http_code}' "$(proxy_url b)/cache/ac/${ACS[$i]}") == 200 ]] || continue
  served=$((served + 1))
  for o in ${OUTS[$i]}; do
    [[ $(curl -s -o /dev/null -w '%{http_code}' "$(proxy_url b)/cache/cas/$o") == 200 ]] || broken=$((broken + 1))
  done
done
log "action results served after restoring into a 10 MiB store: $served of $ACTIONS (outputs missing: $broken)"
assert_ge "$served" 10 "action results still served (a 10 MiB store holds about 15 of 40 actions)"
assert_eq "$broken" 0 "served action results with a missing output"
proxy_stop b
