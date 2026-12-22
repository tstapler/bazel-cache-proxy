#!/usr/bin/env bash
# One phase ("cold" or "warm") of the large-blob proof against the real GitHub Actions cache.
# Cold: PUT deterministic incompressible blobs through the proxy and flush (block upload).
# Warm: a fresh runner restores them and must serve them back byte-identical (sha256).
# Requires ACTIONS_RESULTS_URL and ACTIONS_RUNTIME_TOKEN (exported by a prior step); never prints them.
# Usage: scripts/gha-large-blob-proof.sh <phase> <proxy-binary> <key-prefix>
set -euo pipefail

phase=$1
proxy_bin=$(cd "$(dirname "$2")" && pwd)/$(basename "$2")
prefix=$3
work=${RUNNER_TEMP:-/tmp}/lb-$phase
rm -rf "$work"; mkdir -p "$work"
summary=${GITHUB_STEP_SUMMARY:-/dev/null}
sizes=(314572800 1073741824) # 300 MiB and 1 GiB

# Deterministic and incompressible: AES-CTR keystream over zeros, so both phases derive the
# same bytes (and hash) without sharing state.
gen() { # <size> -> stdout
  local key
  key=$(printf 'bazel-cache-proxy-large-blob-%s' "$1" | sha256sum | cut -c1-64)
  head -c "$1" /dev/zero | openssl enc -aes-256-ctr -K "$key" \
    -iv 00000000000000000000000000000000 -nosalt
}

cat >"$work/config.toml" <<TOML
[backend]
type = "gha"
prefix = "$prefix"
root = "$work/store"
max_blob_bytes = "2 GiB"
TOML

RUST_LOG=info "$proxy_bin" serve --config "$work/config.toml" >"$work/proxy.log" 2>&1 &
proxy_pid=$!
trap 'kill "$proxy_pid" 2>/dev/null || true' EXIT
# Restoring 1.3 GB of packs happens before the server listens.
for _ in $(seq 4500); do
  kill -0 "$proxy_pid" 2>/dev/null || break
  curl -fsS http://127.0.0.1:9090/healthz >/dev/null 2>&1 && break
  sleep 0.2
done
curl -fsS http://127.0.0.1:9090/healthz >/dev/null 2>&1 || { echo "proxy not healthy:" >&2; cat "$work/proxy.log" >&2; exit 1; }

fail() { echo "FAIL: $*" >&2; echo "--- proxy log ---" >&2; cat "$work/proxy.log" >&2; exit 1; }

if [[ $phase == cold ]]; then
  for size in "${sizes[@]}"; do
    gen "$size" >"$work/blob"
    hash=$(sha256sum "$work/blob" | cut -d' ' -f1)
    code=$(curl -sS -m 900 -o /dev/null -w '%{http_code}' -T "$work/blob" "http://127.0.0.1:9090/cache/cas/$hash")
    [[ $code == 200 || $code == 201 || $code == 204 ]] || fail "PUT of $size bytes returned HTTP $code"
    rm -f "$work/blob"
  done
  start=$(date +%s)
  code=$(curl -sS -m 2400 -o "$work/flush.json" -w '%{http_code}' -X POST http://127.0.0.1:9090/admin/flush)
  elapsed=$(( $(date +%s) - start ))
  [[ $code == 200 ]] || fail "flush returned HTTP $code: $(cat "$work/flush.json")"
  flush=$(cat "$work/flush.json")
  echo "flush took ${elapsed}s: $flush"
  uploaded=$(grep -Eo '"packs_uploaded":[0-9]+' <<<"$flush" | grep -Eo '[0-9]+$' || echo 0)
  (( uploaded >= 2 )) || fail "expected >= 2 packs uploaded (one per large blob), got $uploaded"
  grep -E "uploaded cache entry" "$work/proxy.log" || true
  { echo "### large-blob cold"; echo "- flush: ${elapsed}s, \`$flush\`"; } | tee -a "$summary"
else
  grep -E "restored cache packs|no cache manifest|restore failed" "$work/proxy.log" || true
  grep -q "restored cache packs" "$work/proxy.log" || fail "warm run did not restore any packs"
  for size in "${sizes[@]}"; do
    want=$(gen "$size" | sha256sum | cut -d' ' -f1)
    code=$(curl -sS -m 900 -o "$work/got" -w '%{http_code}' "http://127.0.0.1:9090/cache/cas/$want")
    [[ $code == 200 ]] || fail "GET of the $size-byte blob returned HTTP $code (not restored?)"
    got=$(sha256sum "$work/got" | cut -d' ' -f1)
    [[ $got == "$want" ]] || fail "blob of $size bytes came back different: $got != $want"
    [[ $(stat -c %s "$work/got") == "$size" ]] || fail "blob of $size bytes came back with a different length"
    rm -f "$work/got"
    echo "OK $size bytes served back byte-identical ($want)"
  done
  { echo "### large-blob warm"; echo "- both blobs restored and verified by sha256"; } | tee -a "$summary"
fi
