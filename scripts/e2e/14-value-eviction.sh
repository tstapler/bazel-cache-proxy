#!/usr/bin/env bash
# Scenario 14: value-aware eviction. A restore that overflows max_local_bytes keeps the actions
# that were slowest to build per byte, not just the newest. Run 1 saves 40 equal-sized actions of
# which every fourth (10) took an hour and the rest a second; run 2 restores into a 10 MiB store
# with the default policy, run 3 with eviction_policy = "lru" (the rollback). No Bazel.
. "$(dirname "$0")/lib.sh"
e2e_init 14-value-eviction
ACTIONS=40
BLOB=300000 # two blobs per action: 24 MB cold set against a 10 MiB limit

put_action() { # <proxy> <n>: two random blobs named by one action result, timed
  local n=$2 i h ac="" d="" secs=1
  ((n % 4 == 0)) && secs=3600
  for i in 1 2; do
    head -c "$BLOB" /dev/urandom >"$work/blob"
    h=$(sha256sum "$work/blob" | cut -d' ' -f1)
    curl -fsS -o /dev/null -T "$work/blob" "$(proxy_url "$1")/cache/cas/$h"
    d+="$h "
  done
  ac=$(printf 'act-%s' "$n" | sha256sum | cut -d' ' -f1)
  python3 -I - "$secs" "$BLOB" $d >"$work/ac.bin" <<'PY'
import sys
secs, n, *hs = sys.argv[1:]
secs, n = int(secs), int(n)
def v(x):
    out = bytearray()
    while x > 127:
        out.append(x & 127 | 128); x >>= 7
    out.append(x); return bytes(out)
def f(tag, b): return bytes([tag << 3 | 2]) + v(len(b)) + b
def ts(s): return bytes([1 << 3]) + v(s)
def digest(h): return f(1, h.encode()) + bytes([2 << 3]) + v(n)
# ExecutedActionMetadata: execution_start (7) and execution_completed (8)
meta = f(7, ts(1000000)) + f(8, ts(1000000 + secs))
sys.stdout.buffer.write(b"".join(f(2, f(1, b"o") + f(2, digest(h))) for h in hs) + f(9, meta))
PY
  curl -fsS -o /dev/null -T "$work/ac.bin" "$(proxy_url "$1")/cache/ac/$ac"
  ACS+=("$ac"); OUTS+=("$d"); SECS+=("$secs")
}

# served_expensive <proxy>: sets SERVED, EXPENSIVE (hour-long actions served) and BROKEN.
count_served() {
  SERVED=0 EXPENSIVE=0 BROKEN=0
  local i o
  for i in "${!ACS[@]}"; do
    [[ $(curl -s -o /dev/null -w '%{http_code}' "$(proxy_url "$1")/cache/ac/${ACS[$i]}") == 200 ]] || continue
    SERVED=$((SERVED + 1))
    ((SECS[i] > 1)) && EXPENSIVE=$((EXPENSIVE + 1))
    for o in ${OUTS[$i]}; do
      [[ $(curl -s -o /dev/null -w '%{http_code}' "$(proxy_url "$1")/cache/cas/$o") == 200 ]] || BROKEN=$((BROKEN + 1))
    done
  done
}

ACS=(); OUTS=(); SECS=()
fake_reset; fake_faults '{}'
RUN_ID=1 proxy_start a 19090 'max_pack_bytes = "4 MiB"'
for n in $(seq 1 "$ACTIONS"); do put_action a "$n"; done
proxy_flush a
assert_eq "$FLUSH_CODE" 200 "run 1 flush: HTTP status"
proxy_stop a

RUN_ID=2 UPLOAD=false proxy_start b 19090 'max_pack_bytes = "4 MiB"' 'max_local_bytes = "10 MiB"'
count_served b
log "value policy: $SERVED of $ACTIONS action results served, $EXPENSIVE of 10 hour-long ones (outputs missing: $BROKEN)"
assert_eq "$EXPENSIVE" 10 "hour-long actions served under the default (value) policy"
assert_ge "$SERVED" 10 "action results still served"
assert_eq "$BROKEN" 0 "served action results with a missing output"
proxy_stop b

RUN_ID=3 UPLOAD=false proxy_start c 19090 'max_pack_bytes = "4 MiB"' 'max_local_bytes = "10 MiB"' 'eviction_policy = "lru"'
count_served c
log "lru policy: $SERVED of $ACTIONS action results served, $EXPENSIVE of 10 hour-long ones (outputs missing: $BROKEN)"
assert_le "$EXPENSIVE" 6 "hour-long actions served under eviction_policy = lru (newest-first keeps only the recent ones)"
assert_eq "$BROKEN" 0 "lru: served action results with a missing output"
proxy_stop c
