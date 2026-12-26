#!/usr/bin/env bash
# Shared harness for the end-to-end scenarios: real Bazel (via bazelisk) against the real proxy
# binary, with the GitHub Actions cache service replaced by crates/bazel-cache-proxy-e2e's
# fake-gha. Every assertion reads Bazel's own build event protocol or the proxy's /admin/stats,
# never just an exit code. Sourced by scripts/e2e/NN-*.sh; see docs/how-to/run-e2e-scenarios.md.
#
# Environment: PROXY_BIN, FAKE_BIN (required); E2E_ROOT (scratch, default ~/.cache/bcp-e2e-run);
# E2E_REPO_CACHE (shared Bazel repository cache); E2E_REAL_GHA=1 talks to the real
# GitHub Actions cache (inside a job that exported ACTIONS_RESULTS_URL/ACTIONS_RUNTIME_TOKEN)
# instead of the fake, and then FAKE_BIN is not needed.
set -euo pipefail

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
: "${PROXY_BIN:?set PROXY_BIN to the bazel-cache-proxy binary}"
[[ ${E2E_REAL_GHA:-0} == 1 ]] || : "${FAKE_BIN:?set FAKE_BIN to the fake-gha binary}"
PROXY_BIN=$(cd "$(dirname "$PROXY_BIN")" && pwd)/$(basename "$PROXY_BIN")
[[ -z ${FAKE_BIN:-} ]] || FAKE_BIN=$(cd "$(dirname "$FAKE_BIN")" && pwd)/$(basename "$FAKE_BIN")
BAZEL=${BAZEL:-$(command -v bazelisk || command -v bazel || true)}
[[ -n $BAZEL ]] || { echo "bazelisk (or a bazel that is bazelisk) is required" >&2; exit 1; }
E2E_ROOT=${E2E_ROOT:-$HOME/.cache/bcp-e2e-run}
E2E_REPO_CACHE=${E2E_REPO_CACHE:-$E2E_ROOT/repo-cache}
FAKE_ADDR=127.0.0.1:18777
declare -A PROXY_PID PROXY_HTTP PROXY_START
FAKE_PID=
SCENARIO=${SCENARIO:-scenario}
PASSED=0

log() { echo "[$SCENARIO] $*" >&2; }
fail() {
  echo "FAIL [$SCENARIO]: $*" >&2
  for f in "$work"/proxy-*.log; do [[ -f $f ]] && { echo "--- tail of $f" >&2; tail -n 40 "$f" >&2; }; done
  echo "--- service entries: $(curl -fsS "http://$FAKE_ADDR/_fake/entries" 2>/dev/null | jq -c '[.[]|{key,size}]' 2>/dev/null)" >&2
  echo "--- service counters: $(curl -fsS "http://$FAKE_ADDR/_fake/counters" 2>/dev/null)" >&2
  exit 1
}
pass() { PASSED=$((PASSED + 1)); log "ok: $*"; }

assert_eq() { [[ "$1" == "$2" ]] || fail "$3: expected '$2', got '$1'"; pass "$3 = $1"; }
isnum() { [[ $1 =~ ^-?[0-9]+(\.[0-9]+)?$ ]] || fail "$2: not a number: '$1'"; }
assert_ge() { isnum "$1" "$3"; awk -v a="$1" -v b="$2" 'BEGIN{exit !(a>=b)}' || fail "$3: expected >= $2, got $1"; pass "$3 = $1 (>= $2)"; }
assert_le() { isnum "$1" "$3"; awk -v a="$1" -v b="$2" 'BEGIN{exit !(a<=b)}' || fail "$3: expected <= $2, got $1"; pass "$3 = $1 (<= $2)"; }

cleanup() {
  local code=$?
  # Stop proxies and wait: a shutdown flush that outlives the script would publish into the next
  # scenario's fake service on the same port. The fake goes last.
  for name in "${!PROXY_PID[@]}"; do kill -KILL "${PROXY_PID[$name]}" 2>/dev/null || true; done
  for name in "${!PROXY_PID[@]}"; do wait "${PROXY_PID[$name]}" 2>/dev/null || true; done
  if [[ -n $FAKE_PID ]]; then kill "$FAKE_PID" 2>/dev/null || true; wait "$FAKE_PID" 2>/dev/null || true; fi
  # Bazel servers started with a per-run output base would otherwise outlive the script.
  for ob in "$work"/ob-*; do
    [[ -d $ob ]] && (cd "$ws" 2>/dev/null && "$BAZEL" --nohome_rc --output_base="$ob" shutdown >/dev/null 2>&1) || true
  done
  rm -rf "$work"/ob-* 2>/dev/null || true
  [[ $code -eq 0 ]] && echo "PASS [$SCENARIO]: $PASSED assertions" >&2
  exit "$code"
}

# e2e_init <scenario>: fresh scratch dir, a private copy of the Bazel workspace, a running fake.
e2e_init() {
  SCENARIO=$1
  work=$E2E_ROOT/$SCENARIO
  ws=$work/ws
  mkdir -p "$E2E_ROOT" "$E2E_REPO_CACHE"
  # Scenarios share fixed ports and run one Bazel at a time; a second one would corrupt both.
  exec 9>"$E2E_ROOT/.lock"
  flock -n 9 || { echo "another e2e scenario is already running (lock $E2E_ROOT/.lock)" >&2; exit 1; }
  rm -rf "$work"; mkdir -p "$work"
  cp -r "$repo/tests/bazel-e2e" "$ws"
  rm -f "$ws"/bazel-* # convenience symlinks from a developer run would be walked by //...
  trap cleanup EXIT
  command -v jq >/dev/null || fail "jq is required"
  [[ ${E2E_REAL_GHA:-0} == 1 ]] || fake_start
}

fake_start() {
  if (exec 3<>"/dev/tcp/${FAKE_ADDR%:*}/${FAKE_ADDR#*:}") 2>/dev/null; then
    fail "something already listens on $FAKE_ADDR (a leftover fake-gha?)"
  fi
  "$FAKE_BIN" --listen "$FAKE_ADDR" --dir "$work/fake" >"$work/fake.log" 2>&1 9>&- &
  FAKE_PID=$!
  wait_http "http://$FAKE_ADDR/_fake/counters" "fake-gha" 50
}

wait_http() { # url what tries(x0.2s)
  local i
  for ((i = 0; i < $3; i++)); do curl -fsS "$1" >/dev/null 2>&1 && return 0; sleep 0.2; done
  fail "$2 did not become healthy at $1"
}

fake() { curl -fsS "http://$FAKE_ADDR/_fake/$1" "${@:2}"; }
fake_faults() { fake faults -X POST -H 'content-type: application/json' -d "$1" >/dev/null; }
fake_counter() { fake counters | jq -r ".$1"; }
fake_reset() { fake reset -X POST >/dev/null; }
fake_keys() { fake entries | jq -r '.[].key'; }
fake_count() { fake entries | jq "[.[]|select(.key|contains(\"$1\"))]|length"; }

# proxy_start <name> <http-port> [extra backend toml...]: a GHA-backed proxy with an empty local
# store, restoring from the fake. Env knobs: RUN_ID (key namespace), UPLOAD (true|false), TOP_TOML.
proxy_start() {
  local name=$1 port=$2; shift 2
  local grpc=$((port + 1)) dir=$work/store-$name
  [[ ${KEEP_STORE:-0} == 1 ]] || rm -rf "$dir"
  if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then fail "port $port is already in use"; fi
  {
    echo "http_addr = \"127.0.0.1:$port\""
    echo "grpc_addr = \"127.0.0.1:$grpc\""
    echo "${TOP_TOML:-}"
    echo '[backend]'
    echo 'type = "gha"'
    echo "prefix = \"${PREFIX:-e2e}\""
    echo "root = \"$dir\""
    echo "upload = ${UPLOAD:-true}"
    echo 'max_blob_bytes = "512 MiB"'
    echo "max_packs = ${MAX_PACKS:-100}"
    printf '%s\n' "$@"
  } >"$work/config-$name.toml"
  local creds=(ACTIONS_RESULTS_URL="http://$FAKE_ADDR" ACTIONS_RUNTIME_TOKEN=fake GITHUB_RUN_ID="${RUN_ID:-1}" GITHUB_RUN_ATTEMPT=1)
  [[ ${E2E_REAL_GHA:-0} != 1 ]] || creds=() # the job's own credentials and run id
  env "${creds[@]}" RUST_LOG=info \
    "$PROXY_BIN" serve --config "$work/config-$name.toml" >"$work/proxy-$name.log" 2>&1 9>&- &
  PROXY_PID[$name]=$!
  # A stale listener on the port would answer /healthz for a proxy that never bound.
  for other in "${!PROXY_HTTP[@]}"; do
    [[ $other != "$name" && ${PROXY_HTTP[$other]} == "$port" && -n ${PROXY_PID[$other]:-} ]] \
      && fail "port $port is still held by proxy $other"
  done
  PROXY_HTTP[$name]=$port
  PROXY_START[$name]=$(date +%s.%N)
  # Restore finishes before the listener binds.
  local i
  for ((i = 0; i < 600; i++)); do
    kill -0 "${PROXY_PID[$name]}" 2>/dev/null || fail "proxy $name exited at startup"
    curl -fsS "http://127.0.0.1:$port/healthz" >/dev/null 2>&1 && return 0
    sleep 0.2
  done
  fail "proxy $name never became healthy"
}

proxy_url() { echo "http://127.0.0.1:${PROXY_HTTP[$1]}"; }
proxy_stats() { curl -fsS "$(proxy_url "$1")/admin/stats"; }
pstat() { proxy_stats "$1" | jq -r "$2"; } # stat <name> <jq filter>

# proxy_flush <name>: sets FLUSH_CODE and FLUSH_JSON; never fails the script itself.
proxy_flush() {
  FLUSH_CODE=$(curl -sS -m "${FLUSH_TIMEOUT:-900}" -o "$work/flush-$1.json" -w '%{http_code}' -X POST "$(proxy_url "$1")/admin/flush")
  FLUSH_JSON=$(cat "$work/flush-$1.json")
  log "flush $1: HTTP $FLUSH_CODE $FLUSH_JSON"
}

# proxy_stop <name>: SIGTERM and wait; sets STOP_SECS to how long the shutdown (incl. flush) took.
proxy_stop() {
  local name=$1 t0
  t0=$(date +%s.%N)
  kill -TERM "${PROXY_PID[$name]}"
  wait "${PROXY_PID[$name]}" 2>/dev/null || true
  STOP_SECS=$(awk -v a="$(date +%s.%N)" -v b="$t0" 'BEGIN{printf "%.1f", a-b}')
  unset "PROXY_PID[$name]" "PROXY_HTTP[$name]"
}

# bazel_run <label> <proxy-name> [flags...]: one `bazel test //...` with a brand-new output base
# (so nothing is served locally) against the named proxy. Sets BZ_RC; BEP in $work/bep-<label>.json.
BZ_FLAGS_CI=(--remote_timeout=3s --remote_retries=1
  --experimental_circuit_breaker_strategy=failure
  --experimental_remote_failure_rate_threshold=10
  --experimental_remote_failure_window_interval=60s
  --remote_cache_compression --remote_download_toplevel)
# The 3 s remote timeout can trip the breaker on a loaded runner even when the proxy is healthy.
# That noise is retried once, and only when the proxy's own counters show no sign of a real
# problem (no dangling results withheld, no CAS misses); anything else is left to fail the scenario.
bazel_run() {
  local label=$1 name=$2
  log "load before bazel $label: $(cut -d' ' -f1-3 /proc/loadavg 2>/dev/null || uptime)"
  _bazel_once "$@"
  if [[ $name != none ]] && grep -Eq 'high failure rate' "$work/bazel-$label.log" \
    && [[ $(pstat "$name" '(.dangling_ac_dropped // 0) + .cas_get.miss') == 0 ]]; then
    echo "::warning::$SCENARIO/$label: circuit breaker tripped with no dangling drops or CAS misses (load $(cut -d' ' -f1-3 /proc/loadavg 2>/dev/null)); retrying once"
    log "retrying bazel $label once after timeout noise"
    _bazel_once "$@"
  fi
}
_bazel_once() {
  local label=$1 name=$2; shift 2
  local ob=$work/ob-$label cache=()
  [[ $name != none ]] && cache=(--remote_cache="$(proxy_url "$name")/cache")
  set +e
  (cd "$ws" && "$BAZEL" --nohome_rc --output_base="$ob" --host_jvm_args=-Xmx2g test \
    --repository_cache="$E2E_REPO_CACHE" --disk_cache= --jobs="${E2E_JOBS:-4}" \
    --build_event_json_file="$work/bep-$label.json" \
    "${cache[@]}" "${BZ_FLAGS_CI[@]}" "$@" -- //... >"$work/bazel-$label.log" 2>&1 9>&-)
  BZ_RC=$?
  set -e
  echo "$BZ_RC" >"$work/rc-$label"
  # Hash the large outputs before the output base goes away (only present when downloaded).
  : >"$work/sha-$label.txt"
  for f in blob_40m.bin blob_300m.bin mid_0.bin; do
    [[ -f $ws/bazel-bin/$f ]] && (cd "$ws/bazel-bin" && sha256sum -- "$f") >>"$work/sha-$label.txt" || true
  done
  (cd "$ws" && "$BAZEL" --nohome_rc --output_base="$ob" shutdown >/dev/null 2>&1 9>&-) || true
  rm -rf "$ob"
  log "bazel $label: rc=$BZ_RC $(bep_summary "$label")"
}

# bazel_publish <label> <proxy-name> [flags...]: a build whose uploads a later assertion depends
# on. Bazel drops an upload that exceeds --remote_timeout and the build still succeeds, so these
# builds wait longer, and every executed action's result must reach the proxy. No breaker retry:
# the retry would mostly hit, and its counts could not show what the first attempt lost.
bazel_publish() {
  local label=$1 name=$2 before executed
  before=$(pstat "$name" .ac_puts)
  log "load before bazel $label: $(cut -d' ' -f1-3 /proc/loadavg 2>/dev/null || uptime)"
  _bazel_once "$@" --remote_timeout=60s
  executed=$(bep_executed "$label")
  assert_ge "$executed" 1 "$label: actions executed"
  assert_ge "$(($(pstat "$name" .ac_puts) - before))" "$executed" "$label: action results stored by the proxy"
}

bep_metric() { # label jq-expr over runnerCount entries ($r)
  jq -s "[.[]|select(.id.buildMetrics)|.buildMetrics.actionSummary.runnerCount[]?|$2]|add // 0" "$work/bep-$1.json"
}
bep_hits() { bep_metric "$1" 'select(.name=="remote cache hit")|.count'; }
bep_executed() { bep_metric "$1" 'select(.name!="total" and .name!="internal" and .name!="remote cache hit")|.count'; }
bep_summary() { echo "remote-hits=$(bep_hits "$1") executed-locally=$(bep_executed "$1")"; }
bep_failed_tests() { jq -s '[.[]|select(.id.testSummary)|select(.testSummary.overallStatus!="PASSED")]|length' "$work/bep-$1.json"; }
bep_tests_passed() { jq -s '[.[]|select(.id.testSummary)|select(.testSummary.overallStatus=="PASSED")]|length' "$work/bep-$1.json"; }

assert_build_ok() { # label
  assert_eq "$BZ_RC" 0 "bazel $1 exit code"
  assert_eq "$(bep_failed_tests "$1")" 0 "bazel $1 failing tests"
  assert_ge "$(bep_tests_passed "$1")" 24 "bazel $1 passing tests"
}
assert_no_breaker() { # label: the circuit breaker must not have disabled the remote cache
  # Bazel 9.3.1 prints "Remote Cache: Call not executed due to a high failure rate." once it trips
  # (checked against a build whose cache address refuses connections).
  if grep -Eiq 'high failure rate|circuit.?breaker' "$work/bazel-$1.log"; then
    fail "bazel $1: the remote circuit breaker tripped: $(grep -Ei 'high failure rate|circuit' "$work/bazel-$1.log" | head -3)"
  fi
  pass "bazel $1: circuit breaker did not trip"
}
# Large outputs must be byte-identical across builds, wherever they came from.
assert_same_blobs() { # label-a label-b
  [[ -s $work/sha-$1.txt ]] || fail "no hashes recorded for $1"
  diff "$work/sha-$1.txt" "$work/sha-$2.txt" >/dev/null || fail "outputs of $1 and $2 differ: $(cat "$work/sha-$1.txt" "$work/sha-$2.txt")"
  pass "output hashes of $1 and $2 are identical ($(wc -l <"$work/sha-$1.txt") files)"
}

# set_salt <text>: edit the one input that only the salted_* actions depend on.
set_salt() { echo "$1" >"$ws/salt.txt"; }

# stat_delta-friendly snapshot: prints the headline numbers of a build for the job summary.
summarize() { # label proxy-name
  local line
  line="$1: remote-hits=$(bep_hits "$1") executed-locally=$(bep_executed "$1") ac_hit_rate=$(pstat "$2" '.ac_get.hit_rate') cas_miss=$(pstat "$2" '.cas_get.miss') dangling_dropped=$(pstat "$2" '.dangling_ac_dropped // 0')"
  log "$line"
  echo "- $SCENARIO / $line" >>"${GITHUB_STEP_SUMMARY:-/dev/null}"
}

# build_chain: three generations of "main" runs (distinct run ids and salts) each restoring the
# previous chain, building, flushing and exiting: the packs and manifests a real repo accumulates.
# Leaves the service holding the chain and the workspace at salt-3. Uses $PACKS.
build_chain() {
  local g
  for g in 1 2 3; do
    set_salt "salt-$g"
    RUN_ID=$((100 + g)) proxy_start "g$g" 19090 "${PACKS[@]}"
    bazel_publish "chain-$g" "g$g"
    assert_build_ok "chain-$g"
    proxy_flush "g$g"
    assert_eq "$FLUSH_CODE" 200 "chain generation $g: flush HTTP status"
    proxy_stop "g$g"
  done
}

# The cache pruner of tstapler/stapler-squad, unmodified, pinned by commit. It talks to GitHub
# only through `gh api`, so a shim on PATH points it at the fake service's REST endpoints.
PRUNER_REPO=tstapler/stapler-squad
PRUNER_LEGACY_SHA=1048efa1b8af3fed7283ead44d701ac58c8f2ea9   # before the pack/manifest chain rule
PRUNER_CURRENT_SHA=521ae7613a2caaf1420fd978b793e7ef72e3b856  # with the chain rule (#2172)
fetch_pruner() { # sha: sets PRUNER_PATH; fails when the download does
  PRUNER_PATH=$E2E_ROOT/pruner-$1.py
  [[ -s $PRUNER_PATH ]] && return 0
  curl -fsSL --retry 3 -o "$PRUNER_PATH.tmp" "https://raw.githubusercontent.com/$PRUNER_REPO/$1/tools/ci/prune-actions-caches.py" \
    && mv "$PRUNER_PATH.tmp" "$PRUNER_PATH"
}
require_pruner() { # sha
  fetch_pruner "$1" && return 0
  echo "::warning::cannot download the pruner at $1"
  [[ ${E2E_REQUIRE_PRUNER:-0} == 1 ]] && fail "cannot download the pruner at $1"
  echo "SKIP [$SCENARIO]: cannot download the pruner at $1" >&2; exit 0
}
install_gh_shim() {
  mkdir -p "$work/bin"
  cp "$repo/scripts/e2e/gh-shim.sh" "$work/bin/gh"
  chmod +x "$work/bin/gh"
}
# run_pruner <script> [--apply]: prints the pruner's report, sets PRUNED to the keys it removed.
run_pruner() {
  local before after
  before=$(fake_keys | sort)
  PATH="$work/bin:$PATH" python3 -I "$1" --repo o/r --default-ref refs/heads/main "${@:2}" | sed 's/^/  pruner: /' >&2
  after=$(fake_keys | sort)
  PRUNED=$(comm -23 <(echo "$before") <(echo "$after"))
  log "pruner removed $(grep -c . <<<"$PRUNED" || true) of $(grep -c . <<<"$before") entries"
}
