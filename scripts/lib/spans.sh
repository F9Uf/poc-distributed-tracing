# Pure helpers over span documents from the otel-v1-apm-span-* indices.
# Requires jq. Sourced by scripts/verify.sh and scripts/verify_test.sh.
#
# A span expectation is "service|name-regex|status|attr" where
#   status: any | ok | error
#   attr:   optional "error.type=<value>", "messaging.destination=<value>"
#           or "customer.id=<value>"

# missing_spans SPANS_JSON < expectations (one per line; see expect_*)
# Prints one line per expectation that no span satisfies (empty = all met).
# Reads stdin, not an array: macOS ships bash 3.2 (no mapfile).
missing_spans() {
  local spans=$1
  local svc name status attr
  while IFS='|' read -r svc name status attr; do
    [ -n "$svc" ] || continue
    local akey="" aval=""
    case "$attr" in
      error.type=*) akey='span.attributes.error@type'; aval=${attr#*=} ;;
      messaging.destination=*) akey='span.attributes.messaging@destination@name'; aval=${attr#*=} ;;
      customer.id=*) akey='span.attributes.customer@id'; aval=${attr#*=} ;;
    esac
    jq -e --arg svc "$svc" --arg name "$name" --arg st "${status:-any}" --arg akey "$akey" --arg aval "$aval" '
      any(.[];
        .serviceName == $svc
        and (.name | test($name))
        and ($st == "any"
             or ($st == "error" and .["status.code"] == 2)
             or ($st == "ok" and .["status.code"] != 2))
        and ($akey == "" or (.[$akey] // "") == $aval))
    ' <<<"$spans" >/dev/null || echo "$svc: no ${status:-any} span matching '$name'${attr:+ ($attr)}"
  done
}

# Expectations per scenario (see the ticket's acceptance list).
expect_happy() {
  printf '%s\n' \
    'order-service|^place order$|ok' \
    'order-service|^httpinventory.Reserve$|ok' \
    'inventory-service|^POST /inventory/reserve$|ok|customer.id=cust-1' \
    'inventory-service|^reserve stock$|ok' \
    'inventory-service|^memstock.Take$|ok' \
    'order-service|^httppayment.Charge$|ok' \
    'payment-service|^POST /payments/charge$|ok' \
    'payment-service|^charge payment$|ok' \
    'order-service|^kafkaevents.PublishOrderEvent$|ok' \
    'order-consumer|^process order.events$|ok' \
    'order-consumer|^handle order event$|ok' \
    'order-consumer|^postgres.Save$|ok' \
    'order-consumer|^INSERT|ok' \
    'order-consumer|^COMMIT$|ok'
}
expect_out_of_stock() {
  printf '%s\n' \
    'inventory-service|^POST /inventory/reserve$|error' \
    'inventory-service|^reserve stock$|error' \
    'inventory-service|^memstock.Take$|error' \
    'order-service|^send order.events$|ok|messaging.destination=order.events' \
    'order-consumer|^process order.events$|ok'
}
expect_declined() {
  printf '%s\n' \
    'payment-service|^POST /payments/charge$|error' \
    'payment-service|^charge payment$|error' \
    'order-service|^compensate order$|ok' \
    'inventory-service|^POST /inventory/release$|ok' \
    'inventory-service|^memstock.Return$|ok' \
    'order-service|^send order.events$|ok|messaging.destination=order.events'
}
expect_timeout() {
  printf '%s\n' \
    'order-service|^HTTP POST$|error|error.type=context.deadlineExceededError' \
    'order-service|^httppayment.Charge$|error' \
    'order-service|^compensate order$|ok' \
    'inventory-service|^POST /inventory/release$|ok'
}
expect_poison() {
  printf '%s\n' \
    'order-consumer|^process order.events$|error' \
    'order-consumer|^postgres.Save$|error' \
    'order-consumer|^send order.events.dlq$|ok|messaging.destination=order.events.dlq'
}
expect_flaky() {
  printf '%s\n' \
    'order-consumer|^attempt 1$|error' \
    'order-consumer|^attempt 2$|error' \
    'order-consumer|^attempt 3$|ok' \
    'order-consumer|^handle order event$|error' \
    'order-consumer|^INSERT|ok'
}

# Spans per service in one trace, for the happy-path "all 4 services" check.
missing_services() {
  local spans=$1 s; shift
  for s in "$@"; do
    jq -e --arg s "$s" 'any(.[]; .serviceName == $s)' <<<"$spans" >/dev/null || echo "no span from service $s"
  done
}
