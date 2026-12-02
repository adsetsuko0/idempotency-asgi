# Design

## Goal
Make unsafe HTTP requests (POST/PATCH) idempotent using the `Idempotency-Key` header.

## State machine

States of a key: `in_progress`, `completed`.

| Current state | Incoming request | Result |
|---|---|---|
| (no record) | any | create `in_progress`, run handler |
| `in_progress`, lock valid | same key | 409 + Retry-After |
| `in_progress`, lock expired | same key | take over: re-lock, run handler |
| `completed`, same fingerprint | same key | replay stored response |
| any, different fingerprint | same key | 422 |

## Fingerprint
SHA-256 of: method + path + query + body.

## Key uniqueness
Unique per (scope, key). Scope = user/tenant id from `scope_getter`.

## Table `idempotency_keys`
| Column | Type | Meaning |
|---|---|---|
| scope | text | owner of the key |
| key | text | value of the Idempotency-Key header |
| fingerprint | bytea | SHA-256 of the request |
| state | text | in_progress / completed |
| locked_until | timestamptz | lock expiry (crash recovery) |
| response_status | int | stored status code |
| response_headers | jsonb | stored headers (without sensitive ones) |
| response_body | bytea | stored body |
| created_at | timestamptz | |
| expires_at | timestamptz | TTL for cleanup |

Primary key: (scope, key).

## Decisions (to fill in as we go)
- Pure ASGI, not BaseHTTPMiddleware: ...
- 5xx policy: ...
- Missing header: ...