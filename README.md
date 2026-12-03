# idempotency-asgi

[![CI](https://github.com/adsetsuko0/idempotency-asgi/actions/workflows/ci.yml/badge.svg)](https://github.com/adsetsuko0/idempotency-asgi/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-blue)
![License](https://img.shields.io/badge/license-MIT-green)

`Idempotency-Key` middleware for ASGI apps (FastAPI, Starlette). It makes `POST` and `PATCH` requests safe to retry: the handler runs once per key, and every retry gets the stored response.

- Pure ASGI, no dependency on FastAPI or Starlette in the core
- Two interchangeable backends: **PostgreSQL** and **Redis** (atomic Lua scripts)
- Handles concurrent duplicates, changed request bodies, and crashed processes
- Fully typed (`mypy --strict`), tested on Python 3.11, 3.12 and 3.13

## The problem

A client sends `POST /payments`, the network hangs, and the client retries. Without protection the server charges the customer twice.

With this middleware the client attaches a unique `Idempotency-Key` header. The first request runs normally and its response is stored. Any retry with the same key gets the stored response back, and the handler is not called again.

## Quickstart

```bash
pip install "idempotency-asgi[redis]"      # or [postgres]
```

```python
import redis.asyncio as aioredis
from fastapi import FastAPI
from idempotency_asgi import IdempotencyMiddleware
from idempotency_asgi.redis_storage import RedisStorage

app = FastAPI()
app.add_middleware(
    IdempotencyMiddleware, storage=RedisStorage(aioredis.from_url("redis://localhost:6379/0"))
)
```

Try it:

```bash
curl -X POST http://localhost:8000/payments \
  -H "Idempotency-Key: pay-1" -H "Content-Type: application/json" \
  -d '{"amount": 100}'
# repeat the same command: same response, plus "Idempotency-Replayed: true"
```

### PostgreSQL backend

The connection pool must be created in an async context, so create it at startup, call `create_schema()` once, and (optionally) run the background cleanup of expired keys:

```python
pool = await asyncpg.create_pool("postgresql://user:pass@host/db")
storage = PostgresStorage(pool)
await storage.create_schema()
async with cleanup_task(storage, interval_seconds=300):
    ...
```

A complete working example, including a lazy storage wrapper (because middleware is built before the pool exists), is in [`examples/demo_app/main.py`](examples/demo_app/main.py). Run the databases with `docker compose up -d`.

### Configuration

| Parameter | Default | Meaning |
|---|---|---|
| `storage` | required | `PostgresStorage` or `RedisStorage` (any object implementing the `Storage` protocol) |
| `scope_getter` | returns `"global"` | Function `scope -> str` that decides who owns a key (user, tenant). Keys are unique per `(scope, key)` |
| `lock_seconds` | 30 | How long a running request holds its key |
| `ttl_seconds` | 86400 | How long a stored response is kept (24 h) |
| `max_body_bytes` | 1 000 000 | Larger request bodies get `413` |
| `max_response_bytes` | 1 000 000 | Larger responses are returned but not stored |
| `require_key` | `False` | If `True`, `POST`/`PATCH` without the header get `400` |

## Behavior

Only `POST` and `PATCH` requests with an `Idempotency-Key` header are handled. Everything else passes through untouched.

| Situation | Result |
|---|---|
| New key | Handler runs, response is stored |
| Same key, same request, already completed | Stored response is returned with `Idempotency-Replayed: true`, handler is not called |
| Same key, request still running | `409 Conflict` with `Retry-After` |
| Same key, different request (method, path, query or body) | `422 Unprocessable Entity` |
| Handler returns `5xx` or raises | Nothing is stored, the key is released, the client may retry |
| Lock expired (process crashed) | Next request takes over the key and runs the handler |
| Streaming or oversized response | Delivered to the client, not stored, key is released |
| Header missing and `require_key=True` | `400 Bad Request` |
| Request body above `max_body_bytes` | `413 Payload Too Large` |

```mermaid
stateDiagram-v2
    [*] --> in_progress: claim (new key)
    in_progress --> completed: handler finished, response stored
    in_progress --> [*]: handler failed (5xx / exception), key released
    in_progress --> in_progress: lock expired, another request takes over
    completed --> [*]: TTL expired
```

The request fingerprint is a SHA-256 of the method, path, sorted query parameters and body. Sensitive headers (`authorization`, `cookie`, `set-cookie`, `proxy-authenticate`) are never written to the storage. The client still receives them in the first response.

## What breaks and how I verified it

| Failure | How it is handled | How it is tested |
|---|---|---|
| 50 identical requests at the same moment | Atomic claim: exactly one wins, the rest get `409` | `test_fifty_parallel_requests_run_handler_once` (middleware), `test_concurrent_claims_only_one_wins` (storage) |
| Client retries with a different body | `422`, handler not called | `test_different_body_returns_422` |
| Handler fails with `5xx` | Key is released so the retry can succeed | `test_5xx_releases_key_so_client_can_retry` |
| Process dies mid-request | Lock expires, next request takes the key over | `test_expired_lock_is_taken_over_after_crash` |
| Process is killed with no cleanup | Same recovery, with a real server process killed | `test_key_recovers_after_process_is_killed` (chaos test) |
| Two users pick the same key | Keys are isolated by scope | `test_scopes_are_isolated` |
| Streaming or huge response | Not stored, not replayed from storage | `test_streaming_response_is_not_stored`, `test_oversized_response_is_not_stored` |
| Secrets in stored responses | Sensitive headers are dropped | `test_sensitive_headers_are_not_replayed` |
| Unbounded table growth | Expired keys are purged in the background (Postgres), `EXPIRE` (Redis) | `tests/test_cleanup.py` |
| Unexpected sequences of operations | Random sequences are compared with a reference model | Hypothesis state machine (40 examples, 30 steps each) |

The same storage and middleware tests run against **both** backends through a parametrized pytest fixture, so the `Storage` protocol is exercised for real. The full suite has 57 tests and runs in CI against real PostgreSQL 16 and Redis 7 service containers.

```bash
docker compose up -d
uv sync
uv run pytest
```

## Design decisions

- **Pure ASGI instead of `BaseHTTPMiddleware`.** `BaseHTTPMiddleware` is awkward with request bodies and streaming. A plain ASGI middleware gives full control over what is read and sent.
- **Atomicity comes from the database.** A "check, then write" sequence breaks under concurrent requests. PostgreSQL uses `INSERT ... ON CONFLICT (scope, key) DO NOTHING`; Redis uses a Lua script, which runs as one uninterruptible unit.
- **`locked_until` instead of a permanent lock.** If a process dies, its key must not stay busy forever. After the lock expires, another request takes the key over atomically (`UPDATE ... WHERE locked_until < now()` in Postgres, the same check inside the Lua script in Redis).
- **Server-side time.** Lock expiry and TTL are computed with the database clock (`now()` in Postgres, `TIME` in Redis), so several app servers cannot disagree about time.
- **Failures are not cached.** A `5xx` response is not stored, so a temporary error does not become permanent for that key. The trade-off: a handler that failed after a side effect may run again.
- **Last response message is held until it is stored.** The client receives the final chunk only after the response is saved, so an immediate retry does not hit a false `409`.
- **Core has no dependencies.** Backends are optional extras (`[postgres]`, `[redis]`), and the `Storage` protocol allows adding more.

## Benchmarks

Overhead for a request with a **new key** (the most expensive path: `claim`, handler, `complete`). 2000 requests per configuration, 20 concurrent, three runs, median shown.

| Configuration | req/s | p50, ms | p95, ms | p99, ms |
|---|---|---|---|---|
| No middleware | 783 | 1.05 | 2.18 | 3.04 |
| Middleware + PostgreSQL | 443 | 39.04 | 65.82 | 78.35 |
| Middleware + Redis | 542 | 29.72 | 52.92 | 61.29 |

Redis is roughly 25% faster than PostgreSQL at p50 and about 20% faster at p99 in this setup.

Caveats:
- Local measurement: app, PostgreSQL and Redis run on one Windows machine, with the databases in Docker. A Linux server will likely show different numbers.
- Requests go through `httpx.ASGITransport`, with no network and no uvicorn, so this measures the library and storage cost only.
- Each request makes two storage calls and 20 requests compete for connections, so latency includes queueing. Throughput is the more meaningful number.
- Run-to-run spread is noticeable (PostgreSQL p50 ranged from 39 to 46 ms).
- Replay latency (retries of a completed key) was not measured.

Reproduce: `uv run python benchmarks/bench.py`

## Limitations

- If a handler runs longer than `lock_seconds`, another request can take over the key and run the handler a second time. Set `lock_seconds` above your slowest handler.
- The middleware sees only HTTP. Side effects such as sending an email or calling an external API are not made idempotent by it. Use the same idempotency key downstream, or commit the key in the same database transaction as your business data.
- Streaming and oversized responses are not stored, so retries of those requests are **not** protected.
- If storing the response fails after the handler succeeded, the client still gets the response and the key is released, so a retry would run the handler again.
- The default scope is `"global"`: all clients share one key space. In real applications pass `scope_getter` (for example, the authenticated user id).
- Redis durability depends on your Redis persistence settings. For payments-grade guarantees prefer PostgreSQL.
- The Hypothesis state machine and the chaos test run against the PostgreSQL backend only.

## Development

```bash
uv sync                    # create the environment
docker compose up -d       # PostgreSQL 16 and Redis 7
uv run pytest              # tests
uv run ruff check .        # lint
uv run ruff format .       # format
uv run mypy                # strict type checking
```

Pre-commit hooks (ruff, ruff format, mypy) run on every commit. The design notes are in [`docs/design.md`](docs/design.md).

## License

MIT