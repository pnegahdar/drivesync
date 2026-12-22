#!/usr/bin/env bash
# Runs one part of internal/engine's tests, so parts can run on separate
# machines. The list comes from the test binary, so a new test always lands in
# exactly one part.
#
#   .github/engine-part.sh PART PARTS [go test flags]
set -euo pipefail
part=$1 parts=$2
shift 2
if ((part < 1 || part > parts)); then
  echo "part $part of $parts" >&2
  exit 2
fi
names=$(go test "$@" -list . ./internal/engine | grep -E '^(Test|Example|Fuzz)')
mine=$(awk -v p="$part" -v n="$parts" 'NR % n == p % n' <<<"$names")
echo "part $part of $parts: $(wc -l <<<"$mine" | tr -d ' ') of $(wc -l <<<"$names" | tr -d ' ') tests"
exec go test "$@" ./internal/engine -run "^($(paste -sd '|' - <<<"$mine"))\$"
