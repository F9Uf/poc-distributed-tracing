#!/usr/bin/env bash
# Fire the six demo scenarios at order-service and print name, HTTP status and
# trace_id for each. Needs: bash, curl, jq.
#
#   BASE_URL            order-service URL (default http://localhost:${ORDER_SERVICE_PORT:-8080})
#   SCENARIOS_OUT       if set, also write TSV lines "name status trace_id order_id" to this file
set -euo pipefail

BASE_URL=${BASE_URL:-http://localhost:${ORDER_SERVICE_PORT:-8080}}
OUT=${SCENARIOS_OUT:-}
[ -z "$OUT" ] || : >"$OUT"

# name|customer_id|item_sku|quantity|amount
SCENARIOS='happy|cust-1|SKU-001|1|50
out_of_stock|cust-1|SKU-RARE|2|50
declined|cust-1|SKU-001|1|20000
timeout|cust-slow|SKU-001|1|50
poison|cust-poison|SKU-001|1|50
flaky|cust-flaky|SKU-001|1|50'

printf '%-14s %-6s %s\n' SCENARIO HTTP TRACE_ID
while IFS='|' read -r name cust sku qty amount; do
  body=$(jq -nc --arg c "$cust" --arg s "$sku" --argjson q "$qty" --argjson a "$amount" \
    '{customer_id:$c,item_sku:$s,quantity:$q,amount:$a}')
  resp=$(mktemp)
  status=$(curl -s -m 15 -o "$resp" -w '%{http_code}' -X POST "$BASE_URL/orders" \
    -H 'content-type: application/json' -d "$body") || status=000
  trace=$(jq -r '.trace_id // ""' "$resp" 2>/dev/null || true)
  order=$(jq -r '.order_id // ""' "$resp" 2>/dev/null || true)
  rm -f "$resp"
  printf '%-14s %-6s %s\n' "$name" "$status" "${trace:--}"
  [ -z "$OUT" ] || printf '%s\t%s\t%s\t%s\n' "$name" "$status" "$trace" "$order" >>"$OUT"
done <<<"$SCENARIOS"
