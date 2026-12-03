import asyncio
import hashlib

from idempotency_asgi.cleanup import cleanup_task
from idempotency_asgi.postgres import PostgresStorage

FP = hashlib.sha256(b"x").digest()


async def _count(storage: PostgresStorage) -> int:
    async with storage._pool.acquire() as conn:
        return int(await conn.fetchval("SELECT count(*) FROM idempotency_keys"))


async def test_purge_removes_only_expired(storage: PostgresStorage) -> None:
    await storage.claim("u1", "old", FP, 30, 1)  # живёт 1 секунду
    await storage.claim("u1", "fresh", FP, 30, 3600)
    await asyncio.sleep(1.5)

    deleted = await storage.purge_expired()

    assert deleted == 1
    assert await _count(storage) == 1


async def test_purge_on_empty_table_returns_zero(storage: PostgresStorage) -> None:
    assert await storage.purge_expired() == 0


async def test_background_cleanup_deletes_expired_keys(storage: PostgresStorage) -> None:
    await storage.claim("u1", "old", FP, 30, 1)
    async with cleanup_task(storage, interval_seconds=0.5):
        await asyncio.sleep(2.5)
    assert await _count(storage) == 0
