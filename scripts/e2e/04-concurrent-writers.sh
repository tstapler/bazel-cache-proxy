#!/usr/bin/env bash
# Scenario 4: two CI runs start from the same manifest and build different changes (a matrix
# job's legs, or a main push and a re-run), then flush. A third run restores. Whatever the merge
# policy, the result must be one consistent chain: nothing dropped on restore and no action
# result without its outputs. 4a flushes one after the other: with PR #21's merging flush
# (E2E_PR21=1) neither run's work may be lost; without it the later manifest hides the earlier
# run's packs (documented). 4b flushes at the same instant: only consistency can be promised,
# because neither publisher can see the other yet.
. "$(dirname "$0")/lib.sh"
e2e_init 04-concurrent-writers
PACKS=('max_pack_bytes = "1 MiB"')

RUN_ID=1 proxy_start seed 19090 "${PACKS[@]}"
bazel_run seed seed
assert_build_ok seed
proxy_flush seed
assert_eq "$FLUSH_CODE" 200 "seed flush HTTP status"
proxy_stop seed

# build_both <run-a> <run-b> <salt-a> <salt-b>: two runs restore the same chain, then each builds.
build_both() {
  RUN_ID=$1 proxy_start a 19090 "${PACKS[@]}"
  RUN_ID=$2 proxy_start b 19190 "${PACKS[@]}"
  set_salt "$3"; bazel_run "build-$3" a; assert_build_ok "build-$3"
  assert_eq "$(bep_executed "build-$3")" 11 "run $1 re-executed only the salted actions"
  set_salt "$4"; bazel_run "build-$4" b; assert_build_ok "build-$4"
  assert_eq "$(bep_executed "build-$4")" 11 "run $2 re-executed only the salted actions"
}
# restore_check <run-id> <salt>...: a new run restores and builds each salt; sets SURVIVORS to
# the number of salts that needed no re-execution.
restore_check() {
  local run=$1; shift
  RUN_ID=$run proxy_start c 19090 "${PACKS[@]}"
  assert_eq "$(pstat c '.restore_degraded')" 0 "run $run: restore degraded"
  assert_eq "$(pstat c '.restore_packs_dropped')" 0 "run $run: packs dropped on restore"
  SURVIVORS=0
  local s
  for s in "$@"; do
    set_salt "$s"; bazel_run "check-$s" c; assert_build_ok "check-$s"
    assert_no_breaker "check-$s"
    [[ $(bep_executed "check-$s") == 0 ]] && SURVIVORS=$((SURVIVORS + 1))
  done
  assert_eq "$(pstat c '.cas_get.miss')" 0 "run $run: CAS misses (no result without its outputs)"
  proxy_stop c
}

# 4a: sequential flushes from the same base.
build_both 2 3 salt-A salt-B
proxy_flush a; assert_eq "$FLUSH_CODE" 200 "run A flush HTTP status"
proxy_flush b; assert_eq "$FLUSH_CODE" 200 "run B flush HTTP status"
proxy_stop a; proxy_stop b
assert_ge "$(fake_count -manifest-)" 3 "manifests in the service (seed, A, B)"
restore_check 4 salt-A salt-B
if [[ ${E2E_PR21:-0} == 1 ]]; then
  assert_eq "$SURVIVORS" 2 "4a: runs whose work survived (merging flush: both)"
else
  assert_ge "$SURVIVORS" 1 "4a: runs whose work survived (last writer wins)"
fi
survivors_4a=$SURVIVORS

# 4b: both flush at the same instant, starting from whatever 4a left.
build_both 5 6 salt-D salt-E
curl -sS -m 600 -o "$work/flush-a.json" -w '%{http_code}\n' -X POST "$(proxy_url a)/admin/flush" >"$work/code-a" &
pa=$!
curl -sS -m 600 -o "$work/flush-b.json" -w '%{http_code}\n' -X POST "$(proxy_url b)/admin/flush" >"$work/code-b" &
pb=$!
wait "$pa" "$pb"
assert_eq "$(cat "$work/code-a")" 200 "simultaneous flush D: HTTP status"
assert_eq "$(cat "$work/code-b")" 200 "simultaneous flush E: HTTP status"
proxy_stop a; proxy_stop b
restore_check 7 salt-D salt-E salt-A
assert_ge "$SURVIVORS" 2 "4b: of D, E and A at least two are intact (one writer always wins, the base survives)"
log "4a survivors: ${survivors_4a:-?}"
