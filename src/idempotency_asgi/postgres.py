from __future__ import annotations

import json

import asyncpg

from idempotency_asgi.storage import ClaimResult, ClaimStatus, StoredResponse

SCHEMA = """
CREATE TABLE IF NOT EXISTS idempotency_keys (
    scope            text        NOT NULL,
    key              text        NOT NULL,
    fingerprint      bytea       NOT NULL,
    state            text        NOT NULL CHECK (state IN ('in_progress', 'completed')),
    locked_until     timestamptz NOT NULL,
    response_status  integer,
    response_headers jsonb,
    response_body    bytea,
    created_at       timestamptz NOT NULL DEFAULT now(),
    expires_at       timestamptz NOT NULL,
    PRIMARY KEY (scope, key)
);
CREATE INDEX IF NOT EXISTS idempotency_keys_expires_at_idx
    ON idempotency_keys (expires_at);
"""

DELETE_EXPIRED = """
DELETE FROM idempotency_keys WHERE scope = $1 AND key = $2 AND expires_at < now()
"""

INSERT_NEW = """
INSERT INTO idempotency_keys (scope, key, fingerprint, state, locked_until, expires_at)
VALUES ($1, $2, $3, 'in_progress',
        now() + make_interval(secs => $4), now() + make_interval(secs => $5))
ON CONFLICT (scope, key) DO NOTHING
RETURNING 1
"""

SELECT_EXISTING = """
SELECT fingerprint, state, response_status, response_headers, response_body,
       GREATEST(1, CEIL(EXTRACT(EPOCH FROM (locked_until - now()))))::int AS retry_after,
       locked_until < now() AS lock_expired
FROM idempotency_keys
WHERE scope = $1 AND key = $2
"""

TAKE_OVER = """
UPDATE idempotency_keys
SET locked_until = now() + make_interval(secs => $3)
WHERE scope = $1 AND key = $2 AND state = 'in_progress' AND locked_until < now()
RETURNING 1
"""

COMPLETE = """
UPDATE idempotency_keys
SET state = 'completed', response_status = $3,
    response_headers = $4::jsonb, response_body = $5
WHERE scope = $1 AND key = $2
"""

RELEASE = """
DELETE FROM idempotency_keys WHERE scope = $1 AND key = $2 AND state = 'in_progress'
"""
PURGE_EXPIRED = """
DELETE FROM idempotency_keys WHERE expires_at < now()
"""


class PostgresStorage:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def create_schema(self) -> None:
        async with self._pool.acquire() as conn:
            await conn.execute(SCHEMA)

    async def claim(
        self,
        scope: str,
        key: str,
        fingerprint: bytes,
        lock_seconds: int,
        ttl_seconds: int,
    ) -> ClaimResult:
        async with self._pool.acquire() as conn:
            # Цикл нужен на случай, если строку удалили между INSERT и SELECT.
            for _ in range(3):
                await conn.execute(DELETE_EXPIRED, scope, key)

                inserted = await conn.fetchval(
                    INSERT_NEW, scope, key, fingerprint, float(lock_seconds), float(ttl_seconds)
                )
                if inserted:
                    return ClaimResult(ClaimStatus.ACQUIRED)

                row = await conn.fetchrow(SELECT_EXISTING, scope, key)
                if row is None:
                    continue

                if bytes(row["fingerprint"]) != fingerprint:
                    return ClaimResult(ClaimStatus.MISMATCH)

                if row["state"] == "completed":
                    headers = [(str(k), str(v)) for k, v in json.loads(row["response_headers"])]
                    response = StoredResponse(
                        status=row["response_status"],
                        headers=headers,
                        body=bytes(row["response_body"]),
                    )
                    return ClaimResult(ClaimStatus.REPLAY, response=response)

                if not row["lock_expired"]:
                    return ClaimResult(ClaimStatus.IN_PROGRESS, retry_after=row["retry_after"])

                # Блокировка просрочена (процесс, вероятно, упал): пробуем перехватить.
                taken = await conn.fetchval(TAKE_OVER, scope, key, float(lock_seconds))
                if taken:
                    return ClaimResult(ClaimStatus.ACQUIRED)
                # Кто-то перехватил раньше нас: повторяем цикл.
        raise RuntimeError("could not claim idempotency key")

    async def complete(self, scope: str, key: str, response: StoredResponse) -> None:
        headers_json = json.dumps(response.headers)
        async with self._pool.acquire() as conn:
            await conn.execute(COMPLETE, scope, key, response.status, headers_json, response.body)

    async def release(self, scope: str, key: str) -> None:
        async with self._pool.acquire() as conn:
            await conn.execute(RELEASE, scope, key)

    async def purge_expired(self) -> int:
        """Delete all expired keys. Returns the number of deleted rows."""
        async with self._pool.acquire() as conn:
            status: str = await conn.execute(PURGE_EXPIRED)
        # asyncpg возвращает строку вида "DELETE 3"
        return int(status.split()[-1])
