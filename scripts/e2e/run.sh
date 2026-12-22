#!/usr/bin/env bash
# Runs one scenario (or all): scripts/e2e/run.sh [NN-name ...]. Builds the proxy and the fake
# GitHub cache service if PROXY_BIN / FAKE_BIN are unset. Needs bazelisk, jq, curl, openssl.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
if [[ -z ${PROXY_BIN:-} || -z ${FAKE_BIN:-} ]]; then
  (cd "$root" && cargo build -p bazel-cache-proxy -p bazel-cache-proxy-e2e)
  export PROXY_BIN=$root/target/debug/bazel-cache-proxy FAKE_BIN=$root/target/debug/fake-gha
fi
scenarios=("$@")
[[ ${#scenarios[@]} -gt 0 ]] || mapfile -t scenarios < <(cd "$here" && ls [0-9][0-9]-*.sh | sed 's/\.sh$//')
for s in "${scenarios[@]}"; do
  echo "=== $s"
  "$here/${s%.sh}.sh"
done
