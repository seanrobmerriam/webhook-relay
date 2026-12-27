# Webhook Relay API

A small service that takes in events from your application and delivers them
to subscriber endpoints over HTTP. Every delivery is signed, failed deliveries
are retried with exponential backoff, and anything that still fails can be
replayed on request.

This document is the contract. The code and the tests follow it.

## Conventions

- All request and response bodies are JSON (`Content-Type: application/json`).
- Timestamps are RFC 3339 in UTC, for example `2026-12-27T01:40:00.123Z`.
- IDs are opaque strings with a type prefix: `ep_` (endpoint), `evt_` (event),
  `dlv_` (delivery).
- Errors use [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457) problem
  details with `Content-Type: application/problem+json`:

  ```json
  {
    "type": "https://webhook-relay.dev/problems/validation",
    "title": "Validation failed",
    "status": 422,
    "detail": "url must use http or https"
  }
  ```

| Status | When |
|--------|------|
| 400 | Body is not valid JSON or has the wrong shape |
| 404 | The resource does not exist |
| 409 | The request conflicts with current state (replaying a delivery that has not failed, reusing an idempotency key with a different body) |
| 422 | The body parsed but a field is invalid |

The service has no authentication. It is meant to sit behind your own gateway
or on a private network.

## Model

- An **endpoint** is a URL that wants to receive events, with a signing secret
  and an optional list of event types it subscribes to.
- An **event** is something that happened in your application: a `type` such
  as `invoice.paid` and a JSON `data` object.
- A **delivery** is one event going to one endpoint. Posting an event creates
  one delivery per matching endpoint. Each HTTP request made for a delivery is
  an **attempt**.

Delivery status moves like this:

```
pending ──► in_flight ──► succeeded
   ▲            │
   │            ▼
   └──(retry)── failed? ──► failed      (attempts used up, or 410 Gone)
                                │
                     replay ────┘──► pending
```

## Endpoints

### `POST /v1/endpoints`

Register a subscriber.

```json
{
  "url": "https://example.com/webhooks",
  "description": "Billing service",
  "event_types": ["invoice.paid", "invoice.voided"]
}
```

- `url` (required): absolute `http` or `https` URL.
- `description` (optional): free text, up to 500 characters.
- `event_types` (optional): event types to receive. Omitted or `null` means
  every event. An empty list is rejected.

`201 Created`

```json
{
  "id": "ep_3f6c2a9e8b7d4c1a9f0e2d3c4b5a6978",
  "url": "https://example.com/webhooks",
  "description": "Billing service",
  "event_types": ["invoice.paid", "invoice.voided"],
  "secret": "whsec_kq0dGJx6mF8vJb3pZ4o5r9TqYw2hN1cE",
  "created_at": "2026-12-27T01:40:00.123Z"
}
```

The `secret` is returned only here. Store it on the receiving side to verify
signatures.

### `GET /v1/endpoints`

`200 OK` with `{"data": [Endpoint, ...]}`, newest first, without secrets.
Deleted endpoints are not listed.

### `GET /v1/endpoints/{id}`

`200 OK` with the endpoint, without its secret. `404` if it does not exist or
was deleted.

### `DELETE /v1/endpoints/{id}`

`204 No Content`. The endpoint stops receiving events. Its deliveries that are
still pending are marked `failed` with the error `endpoint deleted`.

### `POST /v1/endpoints/{id}/replay`

Replay every `failed` delivery for this endpoint.

```json
{ "since": "2026-12-27T00:00:00Z" }
```

`since` is optional and limits the replay to deliveries created at or after
that time.

`202 Accepted` with `{"replayed": 3}`.

## Events

### `POST /v1/events`

Take in an event and fan it out to every endpoint subscribed to its type.

```json
{
  "type": "invoice.paid",
  "data": { "invoice_id": "inv_123", "amount": 4200, "currency": "USD" }
}
```

- `type` (required): 1 to 100 characters of letters, digits, `.`, `_`, `-`.
- `data` (required): any JSON object.

Optional header `Idempotency-Key` (1 to 255 visible ASCII characters).
Sending the same key again with the same body returns the original event with
`200 OK` and an `Idempotent-Replayed: true` header, and creates no new
deliveries. Sending the same key with a different body returns `409`. Bodies
are compared as JSON, so key order does not matter.

`202 Accepted`

```json
{
  "id": "evt_9a8b7c6d5e4f40312a1b2c3d4e5f6a7b",
  "type": "invoice.paid",
  "data": { "invoice_id": "inv_123", "amount": 4200, "currency": "USD" },
  "created_at": "2026-12-27T01:41:00.000Z",
  "deliveries": [
    { "id": "dlv_...", "endpoint_id": "ep_...", "status": "pending" }
  ]
}
```

### `GET /v1/events/{id}`

`200 OK` with the same shape as above, with current delivery statuses.

## Deliveries

### `GET /v1/deliveries`

Query parameters, all optional:

- `status`: `pending`, `in_flight`, `succeeded` or `failed`
- `endpoint_id`
- `event_id`
- `limit`: 1 to 100, default 50

`200 OK` with `{"data": [Delivery, ...]}`, newest first.

```json
{
  "id": "dlv_...",
  "event_id": "evt_...",
  "endpoint_id": "ep_...",
  "status": "failed",
  "attempt_count": 12,
  "next_attempt_at": null,
  "last_status_code": 500,
  "last_error": "HTTP 500",
  "created_at": "2026-12-27T01:41:00.000Z",
  "updated_at": "2026-12-27T03:12:44.512Z"
}
```

### `GET /v1/deliveries/{id}`

`200 OK` with the delivery and its attempts, oldest first:

```json
{
  "id": "dlv_...",
  "status": "succeeded",
  "attempts": [
    {
      "number": 1,
      "started_at": "2026-12-27T01:41:00.010Z",
      "duration_ms": 31,
      "status_code": 503,
      "error": "HTTP 503",
      "response_body": "upstream unavailable"
    }
  ]
}
```

`response_body` keeps at most the first 1,024 bytes.

### `POST /v1/deliveries/{id}/replay`

Send a `failed` delivery again, starting a fresh retry cycle. `202 Accepted`
with the delivery. `409` if the delivery is not `failed` or its endpoint has
been deleted.

## How deliveries are sent

Each attempt is an HTTP `POST` to the endpoint URL with this body:

```json
{
  "id": "evt_...",
  "type": "invoice.paid",
  "timestamp": "2026-12-27T01:41:00.000Z",
  "data": { "invoice_id": "inv_123", "amount": 4200, "currency": "USD" }
}
```

### Signing

Requests are signed following the
[Standard Webhooks](https://www.standardwebhooks.com/) specification, so any
of its verification libraries can check them:

| Header | Value |
|--------|-------|
| `webhook-id` | The event ID. It stays the same across retries and replays, so receivers can drop duplicates. |
| `webhook-timestamp` | Unix seconds when this attempt was sent. |
| `webhook-signature` | `v1,` followed by base64 of HMAC-SHA256 over `{webhook-id}.{webhook-timestamp}.{body}`. |

The HMAC key is the base64-decoded part of the secret after `whsec_`.
Receivers should reject requests whose timestamp is more than five minutes
from their own clock.

### Outcomes

- Any `2xx` response: the delivery `succeeded`.
- `410 Gone`: the receiver asked us to stop. The delivery `failed` at once.
- Any other response, a timeout or a connection error: the attempt failed and
  the delivery is retried.

### Retries

The delay before retry `n` (counting from 1) is
`min(base_delay × 2^(n-1), max_delay)`, with equal jitter: half of that delay
is fixed and the other half is random. If the response to the failed attempt
was `429` or `503` with a `Retry-After` header in seconds, that value is used
instead, still capped at `max_delay`.

After `max_attempts` attempts in one cycle, the delivery is `failed`.

Defaults, all set through environment variables:

| Variable | Default |
|----------|---------|
| `RELAY_MAX_ATTEMPTS` | 12 |
| `RELAY_BASE_DELAY_MS` | 5000 |
| `RELAY_MAX_DELAY_MS` | 3600000 (1 hour) |
| `RELAY_REQUEST_TIMEOUT_MS` | 10000 |

With the defaults the retry delays run 5s, 10s, 20s and so on up to an hour,
so a delivery that never succeeds is attempted for between about 1.2 and 2.4
hours, depending on jitter, before it is marked failed.

### Crash safety

A worker claims a due delivery by moving it to `in_flight` with a lease. If
the process dies mid-attempt, the lease runs out and the delivery is picked up
again, so delivery is at least once. Receivers use `webhook-id` to drop
duplicates.

## Health

### `GET /healthz`

`200 OK` with `{"status": "ok"}`.
