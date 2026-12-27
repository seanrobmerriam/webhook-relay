# webhook-relay

A webhook relay API in Rust. Your application posts events to it; it delivers
each one to every subscribed endpoint as a signed HTTP request, retries
failures with exponential backoff, and lets you replay whatever still failed.

- **Signed deliveries** following the [Standard Webhooks](https://www.standardwebhooks.com/)
  spec, so receivers can verify them with any of its libraries.
- **Retries** with exponential backoff and jitter, `Retry-After` support, and
  `410 Gone` to stop.
- **Replay** of one failed delivery or every failed delivery for an endpoint.
- **Idempotent intake** with an `Idempotency-Key` header.
- **At-least-once delivery** that survives a crash mid-attempt.
- **A full attempt log** for every delivery: status, timing and the start of
  the response body.

The contract is in [docs/API.md](docs/API.md). CI runs the walkthrough script
below against the Docker image on every push.

## Run it

With Docker:

```sh
docker compose up -d --build   # relay on :8080, demo receiver on :9090
RECEIVER_HOOKS_URL=http://receiver:9090 ./scripts/demo.sh
```

Or with Cargo, in two terminals:

```sh
RELAY_BASE_DELAY_MS=200 RELAY_MAX_DELAY_MS=2000 RELAY_MAX_ATTEMPTS=4 cargo run --bin webhook-relay
cargo run --bin demo-receiver
```

then `./scripts/demo.sh` in a third. The demo needs `curl` and `jq`.

The short retry delays keep the demo to a few seconds. Leave them out for the
real defaults.

## Walkthrough with curl

Register an endpoint. The secret comes back only here:

```sh
curl -s localhost:8080/v1/endpoints -H 'content-type: application/json' -d '{
  "url": "http://localhost:9090/hooks/billing",
  "event_types": ["invoice.paid"]
}'
```

```json
{
  "id": "ep_4889493e3e7a42fe89ea5434013787f3",
  "url": "http://localhost:9090/hooks/billing",
  "description": null,
  "event_types": ["invoice.paid"],
  "secret": "whsec_P//XjZGTF2GtNe/YMx4oZaZsf/4Sb4mj",
  "created_at": "2026-12-27T01:49:22.101Z"
}
```

If you are using the demo receiver, give it the secret and tell it how to
behave (`ok`, `flaky` or `down`):

```sh
curl -s -X PUT localhost:9090/config/billing -H 'content-type: application/json' \
  -d '{"secret": "whsec_P//XjZGTF2GtNe/YMx4oZaZsf/4Sb4mj", "mode": "flaky"}'
```

Post an event:

```sh
curl -s localhost:8080/v1/events -H 'content-type: application/json' \
  -H 'Idempotency-Key: order-42' \
  -d '{"type": "invoice.paid", "data": {"invoice_id": "inv_123", "amount": 4200}}'
```

```json
{
  "id": "evt_95dd5a9f6642405d84ef1cbd1238bbc5",
  "type": "invoice.paid",
  "data": { "amount": 4200, "invoice_id": "inv_123" },
  "created_at": "2026-12-27T01:49:22.163Z",
  "deliveries": [
    { "id": "dlv_cc2b163958fa48b0bac137fe14bfcff6", "endpoint_id": "ep_4889493e3e7a42fe89ea5434013787f3", "status": "pending" }
  ]
}
```

Sending the same request again with the same key returns this event with
`200 OK` and creates nothing new. The same key with a different body is a
`409`.

Watch the delivery. The flaky receiver answers 503 with `Retry-After: 1`
twice, then 200:

```sh
curl -s localhost:8080/v1/deliveries/dlv_cc2b163958fa48b0bac137fe14bfcff6
```

```json
{
  "id": "dlv_cc2b163958fa48b0bac137fe14bfcff6",
  "status": "succeeded",
  "attempt_count": 3,
  "last_status_code": 200,
  "attempts": [
    { "number": 1, "status_code": 503, "error": "HTTP 503", "response_body": "warming up, try again" },
    { "number": 2, "status_code": 503, "error": "HTTP 503", "response_body": "warming up, try again" },
    { "number": 3, "status_code": 200, "error": null, "response_body": "thanks, finally" }
  ]
}
```

(Trimmed; the full shape is in the spec.)

Find what failed, and replay it once the receiver is fixed:

```sh
curl -s 'localhost:8080/v1/deliveries?status=failed'
curl -s -X POST localhost:8080/v1/deliveries/dlv_.../replay
curl -s -X POST localhost:8080/v1/endpoints/ep_.../replay \
  -H 'content-type: application/json' -d '{"since": "2026-12-27T00:00:00Z"}'
```

A replay starts a fresh retry cycle. Attempt numbers keep counting, so the
log shows the delivery's whole history.

## Verifying a delivery

Each request carries three headers, for example:

```
webhook-id: evt_95dd5a9f6642405d84ef1cbd1238bbc5
webhook-timestamp: 1798336162
webhook-signature: v1,K5oZfzN95Z9UVu1EsfQmfVNQhnkZ2pj9o9NDN/H/pI4=
```

The signature is base64 HMAC-SHA256 over `{webhook-id}.{webhook-timestamp}.{body}`,
keyed with the base64-decoded part of the secret after `whsec_`. Any
Standard Webhooks library verifies it. In Rust, `webhook_relay::signing::verify`
does the same check with the five-minute timestamp tolerance and a
constant-time comparison; `src/bin/demo-receiver.rs` shows it in use.

`webhook-id` stays the same across retries and replays, so receivers can drop
duplicates.

## Retry schedule

The delay before retry `n` is `min(base × 2^(n-1), max)` with equal jitter,
so each wait is between half and all of that. With the defaults the waits run
5s, 10s, 20s and so on up to an hour, over 12 attempts, so a dead receiver is
tried for roughly 1.2 to 2.4 hours before the delivery is marked failed.

- `2xx`: succeeded.
- `410 Gone`: failed at once.
- `429` or `503` with `Retry-After: <seconds>`: wait that long, capped at the
  max delay.
- Anything else, a timeout or a connection error: retry.

Redirects are never followed, so a signed request only goes where the
endpoint says.

## Configuration

| Variable | Default | |
|----------|---------|---|
| `BIND_ADDR` | `0.0.0.0:8080` | |
| `DATABASE_PATH` | `webhook-relay.db` | SQLite file |
| `RELAY_MAX_ATTEMPTS` | `12` | Attempts per retry cycle |
| `RELAY_BASE_DELAY_MS` | `5000` | First retry delay |
| `RELAY_MAX_DELAY_MS` | `3600000` | Longest retry delay |
| `RELAY_REQUEST_TIMEOUT_MS` | `10000` | Per attempt |
| `RELAY_POLL_INTERVAL_MS` | `500` | How often an idle worker looks for due retries |
| `RELAY_BATCH_SIZE` | `16` | Deliveries sent at once |
| `RUST_LOG` | `info` | |

## How it's built

- **axum** for the API, **reqwest** for outbound calls, **SQLite** (rusqlite,
  WAL mode) for storage. Every query runs on Tokio's blocking pool.
- **Claiming with leases.** The worker moves due deliveries to `in_flight`
  with a lease longer than the request timeout. If the process dies
  mid-attempt, the lease runs out and the next pass picks the delivery up.
  That gives at-least-once delivery, and `webhook-id` lets receivers dedupe.
- **Fan-out is one transaction.** An event and all of its deliveries are
  written together, so a crash can't leave an event half fanned out.
- **The retry schedule is a pure function** (`RetryPolicy::next`), tested on
  its own.
- **Time is injected.** The API and worker read a `Clock`, and tests step
  through retry schedules with a manual clock instead of sleeping. Jitter is
  injectable for the same reason.
- **Tests hit a real HTTP receiver** on a random local port rather than a
  mock, so signing, headers and response handling run for real.
- Errors are [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457) problem
  details.

```sh
cargo test
```

## What it doesn't do yet

- **No authentication.** Run it behind your own gateway or on a private
  network.
- **No outbound address filtering.** An endpoint URL can point at an internal
  address, so a public deployment would need SSRF protection.
- **One process.** SQLite with a single writer suits one node. Several
  workers would need Postgres and `SELECT ... FOR UPDATE SKIP LOCKED` in
  place of the current claim query.
- **No secret rotation endpoint.** Verification already accepts several
  signatures in one header, which is how rotation would work.
- **No retention policy** for old events and attempts.
