#!/usr/bin/env bash
# Stand-in for `gh api` that serves the fake GitHub cache service's REST endpoints, so the real
# cache pruner can run unmodified. Supports -X METHOD, --paginate, --jq EXPR and one path.
set -euo pipefail
method=GET; jq_expr=; path=
shift # "api"
while [[ $# -gt 0 ]]; do
  case $1 in
    -X) method=$2; shift 2 ;;
    --jq) jq_expr=$2; shift 2 ;;
    --paginate) shift ;;
    -*) shift ;;
    *) path=$1; shift ;;
  esac
done
out=$(curl -fsS -X "$method" "http://${FAKE_ADDR:-127.0.0.1:18777}/${path%%\?*}") || exit 1
if [[ -n $jq_expr ]]; then
  # gh prints strings raw and everything else as compact JSON, one value per line.
  jq -r "($jq_expr) | if type == \"string\" then . else tojson end" <<<"$out"
elif [[ -n $out ]]; then
  jq -c . <<<"$out"
fi
