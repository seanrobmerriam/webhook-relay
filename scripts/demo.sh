#!/usr/bin/env bash
# Walks through the relay end to end against the demo receiver:
# signed delivery, retries, a failure, a replay and idempotent intake.
#
# Start both services first, with short retry delays so the demo is quick:
#   docker compose up -d --build      (or see README for cargo run)
#
# Needs curl and jq. Exits non-zero if anything does not behave as described.
set -euo pipefail

RELAY=${RELAY_URL:-http://localhost:8080}
RECEIVER=${RECEIVER_URL:-http://localhost:9090}
# Where the relay can reach the receiver. Inside docker compose this is the
# service name, not localhost.
HOOKS=${RECEIVER_HOOKS_URL:-$RECEIVER}

say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
fail() { printf '\033[31mFAIL: %s\033[0m\n' "$*" >&2; exit 1; }
api() {
  local method=$1 url=$2
  shift 2
  curl -sS --noproxy '*' -X "$method" -H 'content-type: application/json' "$@" "$url"
}

wait_for() {
  local name=$1 url=$2
  for _ in $(seq 1 60); do
    if curl -sf --noproxy '*' "$url" >/dev/null 2>&1; then return 0; fi
    sleep 0.5
  done
  fail "$name did not come up at $url"
}

# Polls a delivery until it reaches the wanted status.
wait_status() {
  local id=$1 want=$2 status=""
  for _ in $(seq 1 120); do
    status=$(api GET "$RELAY/v1/deliveries/$id" | jq -r .status)
    if [ "$status" = "$want" ]; then return 0; fi
    sleep 0.5
  done
  fail "delivery $id is $status, expected $want"
}

wait_for relay "$RELAY/healthz"
wait_for receiver "$RECEIVER/healthz"

say "Register two endpoints"
billing=$(api POST "$RELAY/v1/endpoints" -d "{
  \"url\": \"$HOOKS/hooks/billing\",
  \"description\": \"Billing service (flaky: fails twice, then recovers)\",
  \"event_types\": [\"invoice.paid\"]
}")
echo "$billing" | jq '{id, url, event_types}'
audit=$(api POST "$RELAY/v1/endpoints" -d "{
  \"url\": \"$HOOKS/hooks/audit\",
  \"description\": \"Audit log (down until we fix it)\"
}")
echo "$audit" | jq '{id, url, event_types}'
billing_id=$(echo "$billing" | jq -r .id)
audit_id=$(echo "$audit" | jq -r .id)

# Hand each secret to the receiver so it can check signatures.
api PUT "$RECEIVER/config/billing" -d "$(echo "$billing" | jq '{secret, mode: "flaky"}')"
api PUT "$RECEIVER/config/audit" -d "$(echo "$audit" | jq '{secret, mode: "down"}')"

say "Post an event with an Idempotency-Key"
key="demo-$(date +%s)-$RANDOM"
body='{"type": "invoice.paid", "data": {"invoice_id": "inv_123", "amount": 4200, "currency": "USD"}}'
event=$(api POST "$RELAY/v1/events" -H "Idempotency-Key: $key" -d "$body")
echo "$event" | jq .
event_id=$(echo "$event" | jq -r .id)
[ "$(echo "$event" | jq '.deliveries | length')" = 2 ] || fail "expected two deliveries"

say "Post it again with the same key: same event, no new deliveries"
code=$(api POST "$RELAY/v1/events" -H "Idempotency-Key: $key" -d "$body" -o /tmp/demo-again.json -w '%{http_code}')
again_id=$(jq -r .id /tmp/demo-again.json)
echo "HTTP $code, id $again_id"
[ "$code" = 200 ] && [ "$again_id" = "$event_id" ] || fail "idempotent replay did not return the original event"

billing_delivery=$(echo "$event" | jq -r --arg ep "$billing_id" '.deliveries[] | select(.endpoint_id == $ep) | .id')
audit_delivery=$(echo "$event" | jq -r --arg ep "$audit_id" '.deliveries[] | select(.endpoint_id == $ep) | .id')

say "Billing answers 503 with Retry-After twice, then 200"
wait_status "$billing_delivery" succeeded
api GET "$RELAY/v1/deliveries/$billing_delivery" |
  jq '{status, attempt_count, attempts: [.attempts[] | {number, status_code, response_body}]}'

say "Audit keeps answering 500 until its attempts run out"
wait_status "$audit_delivery" failed
api GET "$RELAY/v1/deliveries/$audit_delivery" |
  jq '{status, attempt_count, last_error, attempts: [.attempts[] | .status_code]}'

say "Fix the audit service and replay everything that failed for it"
api PUT "$RECEIVER/config/audit" -d "$(echo "$audit" | jq '{secret, mode: "ok"}')"
replayed=$(api POST "$RELAY/v1/endpoints/$audit_id/replay")
echo "$replayed" | jq .
[ "$(echo "$replayed" | jq .replayed)" = 1 ] || fail "expected one replayed delivery"
wait_status "$audit_delivery" succeeded
api GET "$RELAY/v1/deliveries/$audit_delivery" | jq '{status, attempt_count, attempts: [.attempts[] | .status_code]}'

say "Every request the receiver got carried a valid signature"
seen=$(api GET "$RECEIVER/received" | jq --arg id "$event_id" '[.data[] | select(.webhook_id == $id)]')
echo "$seen" | jq -c '.[] | {hook, answered, verified}'
[ "$(echo "$seen" | jq 'all(.verified)')" = true ] || fail "a request failed signature verification"

say "Done"
