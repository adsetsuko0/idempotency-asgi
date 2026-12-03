import os
from collections.abc import AsyncIterator

import asyncpg
import pytest

from idempotency_asgi.postgres import PostgresStorage

DSN = os.environ.get("DATABASE_URL", "postgresql://idem:idem@localhost:5432/idem")


@pytest.fixture
async def storage() -> AsyncIterator[PostgresStorage]:
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=20)
    assert pool is not None
    store = PostgresStorage(pool)
    await store.create_schema()
    await pool.execute("TRUNCATE idempotency_keys")
    yield store
    await pool.close()
