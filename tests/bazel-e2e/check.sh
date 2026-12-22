#!/bin/sh
# Passes when the group file exists and holds the expected number of leaf lines.
set -eu
test -s "$1"
test "$(grep -c '^leaf-' "$1")" = 10
