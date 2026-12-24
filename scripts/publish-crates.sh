#!/usr/bin/env bash
# Publishes the workspace crates in dependency order. Safe to re-run: versions already
# on crates.io are skipped, and rate-limit rejections are retried.
set -euo pipefail

CRATES=(core disk s3 gcs gha sqlite)
RETRY_SECONDS=${RETRY_SECONDS:-600} # crates.io allows one new crate per 10 minutes past its burst
MAX_ATTEMPTS=${MAX_ATTEMPTS:-6}

published() { # name version
  local status
  status=$(curl -sS --retry 3 -o /dev/null -w '%{http_code}' \
    -A 'bazel-cache-proxy release workflow' "https://crates.io/api/v1/crates/$1/$2")
  case $status in
    200) return 0 ;;
    404) return 1 ;;
    *) echo "crates.io returned HTTP $status for $1 $2" >&2; exit 1 ;;
  esac
}

publish() { # name
  local version log attempt
  version=$(cargo pkgid -p "$1")
  version=${version##*[#@]}
  log=$(mktemp)
  for ((attempt = 1; attempt <= MAX_ATTEMPTS; attempt++)); do
    if published "$1" "$version"; then
      echo "$1 $version is on crates.io, skipping"
      return 0
    fi
    if cargo publish -p "$1" --no-verify 2>&1 | tee "$log"; then
      return 0
    fi
    grep -qE '429 Too Many Requests|too many (new crates|versions|updates)' "$log" || return 1
    ((attempt < MAX_ATTEMPTS)) || break
    echo "rate limited; retrying $1 in ${RETRY_SECONDS}s"
    sleep "$RETRY_SECONDS"
  done
  echo "$1 still rate limited after $MAX_ATTEMPTS attempts" >&2
  return 1
}

for suffix in "${CRATES[@]}"; do
  publish "bazel-cache-proxy-$suffix"
done
publish bazel-cache-proxy
