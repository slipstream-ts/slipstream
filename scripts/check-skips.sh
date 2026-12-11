#!/usr/bin/env bash
# Fails when a test run skipped a test. A skipped test is a test that did not run.
#
#   scripts/check-skips.sh node <node-test.log>
#   scripts/check-skips.sh bun  <bun-test.log> <node-test.log>
#
# The one allowed skip is a test gated on ELECTRIC_TEST_ALTER_SYSTEM: it changes
# server-wide Postgres settings, so CI runs it alone in its own step instead of next
# to the concurrent suites. Node prints its reason; Bun prints only a count, so the
# Bun allowance is taken from the Node log of the same files.
set -euo pipefail

kind=$1
log=$2
allowed_reason='# needs ELECTRIC_TEST_ALTER_SYSTEM=1'

case "$kind" in
  node)
    skipped=$(grep -oE '^ℹ skipped [0-9]+' "$log" | awk '{print $3}' | tail -1 || true)
    allowed=$(grep -cF "$allowed_reason" "$log" || true)
    ;;
  bun)
    skipped=$(grep -E '^ *[0-9]+ skip$' "$log" | awk '{print $1}' | tail -1 || true)
    allowed=$(grep -cF "$allowed_reason" "$3" || true)
    ;;
  *)
    echo "usage: $0 node|bun <log> [node-log]" >&2
    exit 2
    ;;
esac

skipped=${skipped:-0}
if [ "$skipped" -gt "$allowed" ]; then
  echo "::error::$kind test run skipped $skipped test(s), $allowed allowed (ELECTRIC_TEST_ALTER_SYSTEM). Remove the skip or make it run in CI."
  grep -E '﹣|# SKIP' "$log" || true
  exit 1
fi
echo "$kind: $skipped skipped, all of them run in the ALTER SYSTEM step."
