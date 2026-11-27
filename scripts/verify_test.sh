#!/usr/bin/env bash
# Tests for scripts/lib/spans.sh against span fixtures captured from a real run.
# Run: scripts/verify_test.sh
set -u
cd "$(dirname "$0")"
. lib/spans.sh
fail=0
check() { # name, expected-missing-count, actual-output
  local n; n=$(printf '%s' "$3" | grep -c . || true)
  if [ "$n" != "$2" ]; then echo "FAIL $1: expected $2 missing, got $n"; printf '%s\n' "$3"; fail=1; else echo "ok   $1"; fi
}
run() { # scenario
  missing_spans "$(cat "testdata/$1.json")" < <("expect_$1")
}
for s in happy out_of_stock declined timeout poison flaky; do check "$s fixture meets expectations" 0 "$(run "$s")"; done
# negative: a scenario's expectations must not pass on another scenario's trace
check "happy expectations fail on poison trace" 3 "$(missing_spans "$(cat testdata/poison.json)" < <(expect_happy))"
check "flaky expectations fail on happy trace" 3 "$(missing_spans "$(cat testdata/happy.json)" < <(expect_flaky))"
check "missing service reported" 1 "$(missing_services "$(cat testdata/out_of_stock.json)" order-service inventory-service payment-service order-consumer)"
exit $fail
