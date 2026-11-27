# OpenSearch access and input validation for scripts/verify.sh.
# Requires curl and jq. Sourced by scripts/verify.sh and scripts/verify_test.sh.

# is_uuid VALUE: canonical lowercase/uppercase UUID (order ids).
is_uuid() {
  [[ $1 =~ ^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$ ]]
}

# is_trace_id VALUE: 32 hex characters (W3C trace id).
is_trace_id() {
  [[ $1 =~ ^[0-9a-fA-F]{32}$ ]]
}

# os_search BASE_URL INDEX BODY_JSON
# Prints the response body on success. An index that does not exist yet (404)
# is normal while ingestion is starting, so it prints an empty result. An
# unreachable OpenSearch or any other error status is fatal: the message goes
# to stderr (and to $FATAL_FILE when set) and the return code is 3.
os_search() {
  local base=$1 index=$2 body=$3 tmp code rc=0
  tmp=$(mktemp)
  code=$(curl -sS -m 20 -o "$tmp" -w '%{http_code}' "$base/$index/_search" \
    -H 'content-type: application/json' -d "$body" 2>&1) || rc=$?
  if [ "$rc" -ne 0 ]; then
    os_fatal "OpenSearch unreachable at $base (curl exit $rc): $code"
    rm -f "$tmp"; return 3
  fi
  case $code in
    2??) cat "$tmp" ;;
    404) echo '{"hits":{"total":{"value":0},"hits":[]}}' ;;
    *)   os_fatal "OpenSearch returned HTTP $code for $index search: $(head -c 300 "$tmp")"
         rm -f "$tmp"; return 3 ;;
  esac
  rm -f "$tmp"
}

os_fatal() {
  echo "verify: $1" >&2
  [ -z "${FATAL_FILE:-}" ] || echo "$1" >"$FATAL_FILE"
}
