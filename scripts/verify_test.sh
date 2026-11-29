#!/usr/bin/env bash
# Tests for scripts/lib/spans.sh against span fixtures captured from a real run.
# Run: scripts/verify_test.sh
set -u
cd "$(dirname "$0")"
. lib/spans.sh
. lib/opensearch.sh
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
check "happy expectations fail on poison trace" 6 "$(missing_spans "$(cat testdata/poison.json)" < <(expect_happy))"
check "flaky expectations fail on happy trace" 4 "$(missing_spans "$(cat testdata/happy.json)" < <(expect_flaky))"
check "missing service reported" 1 "$(missing_services "$(cat testdata/out_of_stock.json)" order-service inventory-service payment-service order-consumer)"
# customer.id baggage must be readable in inventory-service (#2)
nocust=$(jq 'map(del(.["span.attributes.customer@id"]))' testdata/happy.json)
check "happy fails when customer.id missing from spans" 1 "$(missing_spans "$nocust" < <(expect_happy))"

# input validation before ids reach SQL / queries
check_rc() { # name, expected-rc, actual-rc
  if [ "$2" != "$3" ]; then echo "FAIL $1: rc $3, want $2"; fail=1; else echo "ok   $1"; fi
}
is_uuid 123e4567-e89b-12d3-a456-426614174000; check_rc "uuid accepted" 0 $?
is_uuid "x' or '1'='1"; check_rc "sql injection rejected as uuid" 1 $?
is_uuid ""; check_rc "empty rejected as uuid" 1 $?
is_trace_id 4bf92f3577b34da6a3ce929d0e0e4736; check_rc "trace id accepted" 0 $?
is_trace_id "4bf92f3577b34da6a3ce929d0e0e47'"; check_rc "bad trace id rejected" 1 $?
is_trace_id 4bf92f35; check_rc "short trace id rejected" 1 $?

# OpenSearch failures must be loud; a missing index is just "no data yet"
FATAL_FILE=$(mktemp); export FATAL_FILE
os_search http://127.0.0.1:1 idx '{}' >/dev/null 2>&1; check_rc "unreachable OpenSearch is fatal" 3 $?
grep -q unreachable "$FATAL_FILE"; check_rc "unreachable message recorded" 0 $?
: >"$FATAL_FILE"
srv=$(mktemp -d); trap 'kill $pid 2>/dev/null; wait $pid 2>/dev/null; rm -rf "$srv" "$FATAL_FILE"' EXIT
cat >"$srv/s.py" <<'PY'
import http.server, sys
class H(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers.get('content-length', 0)))
        code = 404 if 'missing' in self.path else 500 if 'broken' in self.path else 200
        self.send_response(code); self.end_headers(); self.wfile.write(b'{"hits":{"total":{"value":7},"hits":[]}}')
    def log_message(self, *a): pass
s = http.server.HTTPServer(('127.0.0.1', 0), H); print(s.server_address[1], flush=True); s.serve_forever()
PY
python3 "$srv/s.py" >"$srv/port" & pid=$!
for _ in 1 2 3 4 5 6 7 8 9 10; do [ -s "$srv/port" ] && break; sleep 0.3; done
base=http://127.0.0.1:$(cat "$srv/port")
out=$(os_search "$base" ok '{}'); check_rc "200 passes through" 0 $?
[ "$(jq -r .hits.total.value <<<"$out")" = 7 ] || { echo "FAIL 200 body"; fail=1; }
out=$(os_search "$base" missing '{}'); check_rc "404 index not found tolerated" 0 $?
[ "$(jq -r .hits.total.value <<<"$out")" = 0 ] || { echo "FAIL 404 empty result"; fail=1; }
: >"$FATAL_FILE"
os_search "$base" broken '{}' >/dev/null 2>&1; check_rc "500 is fatal" 3 $?
grep -q "HTTP 500" "$FATAL_FILE"; check_rc "500 message recorded" 0 $?
exit $fail
