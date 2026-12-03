import os
from collections.abc import AsyncIterator

import asyncpg
import pytest
import redis.asyncio as aioredis

from idempotency_asgi.postgres import PostgresStorage
from idempotency_asgi.redis_storage import RedisStorage
from idempotency_asgi.storage import Storage

DSN = os.environ.get("DATABASE_URL", "postgresql://idem:idem@localhost:5432/idem")
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")


@pytest.fixture(params=["postgres", "redis"])
async def storage(request: pytest.FixtureRequest) -> AsyncIterator[Storage]:
    if request.param == "postgres":
        pool = await asyncpg.create_pool(DSN, min_size=1, max_size=20)
        if pool is None:
            raise RuntimeError("could not create connection pool")
        store = PostgresStorage(pool)
        await store.create_schema()
        await pool.execute("TRUNCATE idempotency_keys")
        yield store
        await pool.close()
    else:
        client = aioredis.from_url(REDIS_URL)
        await client.flushdb()
        yield RedisStorage(client)
        await client.aclose()


@pytest.fixture
async def pg_storage() -> AsyncIterator[PostgresStorage]:
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=20)
    if pool is None:
        raise RuntimeError("could not create connection pool")
    store = PostgresStorage(pool)
    await store.create_schema()
    await pool.execute("TRUNCATE idempotency_keys")
    yield store
    await pool.close()
