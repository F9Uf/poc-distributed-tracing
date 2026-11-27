#!/usr/bin/env bash
# Fire the scenarios against the running stack and assert, per trace_id,
# against OpenSearch (spans, logs) and Postgres (orders rows).
# Needs: bash, curl, jq, docker compose (for psql inside the postgres container).
#
#   BASE_URL            order-service URL        (default http://localhost:${ORDER_SERVICE_PORT:-8080})
#   OPENSEARCH_URL      OpenSearch URL           (default http://localhost:${OPENSEARCH_PORT:-9200})
#   PSQL_CMD            command that runs psql   (default: docker compose exec -T postgres psql -U orders -d orders -At)
#   VERIFY_TIMEOUT      seconds to wait for ingestion, per run (default 300)
#   VERIFY_INTERVAL     seconds between polls    (default 3)
set -uo pipefail
cd "$(dirname "$0")"
. lib/spans.sh
. lib/opensearch.sh

BASE_URL=${BASE_URL:-http://localhost:${ORDER_SERVICE_PORT:-8080}}
OS=${OPENSEARCH_URL:-http://localhost:${OPENSEARCH_PORT:-9200}}
PSQL_CMD=${PSQL_CMD:-${COMPOSE:-docker compose} exec -T postgres psql -U orders -d orders -At}
TIMEOUT=${VERIFY_TIMEOUT:-300}
INTERVAL=${VERIFY_INTERVAL:-3}

tsv=$(mktemp); FATAL_FILE=$(mktemp); export FATAL_FILE; trap 'rm -f "$tsv" "$FATAL_FILE"' EXIT
SCENARIOS_OUT=$tsv BASE_URL=$BASE_URL ./scenarios.sh || exit 1
echo

# Expected HTTP status, order status row and (informational) description.
expected_http()   { case $1 in happy|poison|flaky) echo 201;; out_of_stock) echo 409;; declined) echo 402;; timeout) echo 504;; esac; }
expected_row()    { case $1 in happy|flaky) echo CONFIRMED;; out_of_stock|declined|timeout) echo FAILED;; poison) echo "";; esac; }

# A missing index is "no data yet"; an unreachable or erroring OpenSearch is
# fatal (recorded in $FATAL_FILE, checked by the polling loop).
spans_for() { # trace_id -> JSON array of span documents
  local out
  out=$(os_search "$OS" 'otel-v1-apm-span-*' "{\"size\":500,\"query\":{\"term\":{\"traceId\":\"$1\"}},\"sort\":[{\"startTime\":\"asc\"}]}" 2>/dev/null) || { echo '[]'; return; }
  jq -c '[.hits.hits[]._source | {serviceName,name,kind,startTime,"status.code","span.attributes.error@type","span.attributes.messaging@destination@name","span.attributes.customer@id"}]' <<<"$out" 2>/dev/null ||
    { os_fatal "unexpected span search response from OpenSearch: $(head -c 200 <<<"$out")"; echo '[]'; }
}
log_count() { # trace_id
  local out
  out=$(os_search "$OS" 'otel-logs' "{\"size\":0,\"track_total_hits\":true,\"query\":{\"term\":{\"traceId\":\"$1\"}}}" 2>/dev/null) || { echo 0; return; }
  jq -r '.hits.total.value // 0' <<<"$out" 2>/dev/null || { os_fatal "unexpected log search response from OpenSearch: $(head -c 200 <<<"$out")"; echo 0; }
}
db_status() { # order_id trace_id -> status of the matching row, or empty
  local out
  out=$($PSQL_CMD -c "select status from orders where id='$1' and trace_id='$2'" </dev/null 2>&1) || { echo "PSQL_ERROR"; return; }
  printf '%s' "$out" | tr -d '[:space:]'
}

# problems NAME STATUS TRACE ORDER -> prints one line per unmet expectation
problems() {
  local name=$1 status=$2 trace=$3 order=$4 spans
  [ "$status" = "$(expected_http "$name")" ] || echo "HTTP status $status, expected $(expected_http "$name")"
  [ -n "$trace" ] || { echo "no trace_id in response"; return; }
  spans=$(spans_for "$trace")
  [ "$spans" != "[]" ] || echo "no spans for trace in OpenSearch yet"
  [ "$name" != happy ] || missing_services "$spans" order-service inventory-service payment-service order-consumer
  "expect_$name" | missing_spans "$spans"
  [ "$(log_count "$trace")" -gt 0 ] 2>/dev/null || echo "no correlated logs in otel-logs for trace"
  local want got; want=$(expected_row "$name"); got=$(db_status "$order" "$trace")
  [ "$got" = "$want" ] || echo "postgres orders row for order $order with this trace_id: got '${got:-none}', expected '${want:-none}'"
}

deadline=$(( $(date +%s) + TIMEOUT ))
fails=0
echo "Verifying (waiting up to ${TIMEOUT}s for ingestion)..."
while IFS=$'\t' read -r name status trace order; do
  # ids are interpolated into SQL and queries: refuse anything but the expected formats
  if ! is_trace_id "$trace"; then
    fails=$((fails + 1)); printf 'FAIL  %-14s trace_id=%s\n        invalid trace_id (want 32 hex characters)\n' "$name" "$trace"; continue
  fi
  if ! is_uuid "$order"; then
    fails=$((fails + 1)); printf 'FAIL  %-14s trace_id=%s\n        invalid order_id %s (want a UUID)\n' "$name" "$trace" "$order"; continue
  fi
  while :; do
    out=$(problems "$name" "$status" "$trace" "$order")
    [ -s "$FATAL_FILE" ] && { echo "verify: aborting, $(cat "$FATAL_FILE")" >&2; exit 2; }
    [ -z "$out" ] && break
    [ "$(date +%s)" -ge "$deadline" ] && break
    sleep "$INTERVAL"
  done
  if [ -z "$out" ]; then
    printf 'PASS  %-14s trace_id=%s\n' "$name" "$trace"
  else
    fails=$((fails + 1))
    printf 'FAIL  %-14s trace_id=%s\n' "$name" "$trace"
    printf '%s\n' "$out" | sed 's/^/        missing: /'
  fi
done <"$tsv"

if [ "$fails" -gt 0 ]; then echo; echo "verify: $fails scenario(s) failed"; exit 1; fi
echo; echo "verify: all scenarios passed"
