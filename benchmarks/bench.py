import asyncio
import os
import statistics
import time
import uuid

import asyncpg
import httpx
import redis.asyncio as aioredis
from fastapi import FastAPI

from idempotency_asgi import IdempotencyMiddleware
from idempotency_asgi.postgres import PostgresStorage
from idempotency_asgi.redis_storage import RedisStorage
from idempotency_asgi.storage import Storage

DSN = os.environ.get("DATABASE_URL", "postgresql://idem:idem@localhost:5432/idem")
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
N = 2000  # запросов на конфигурацию
WARMUP = 100
CONCURRENCY = 20


def make_app(storage: Storage | None) -> FastAPI:
    app = FastAPI()

    @app.post("/pay")
    async def pay(payload: dict[str, int]) -> dict[str, int]:
        return payload

    if storage is not None:
        app.add_middleware(IdempotencyMiddleware, storage=storage)
    return app


async def measure(app: FastAPI) -> list[float]:
    latencies: list[float] = []
    transport = httpx.ASGITransport(app=app)
    sem = asyncio.Semaphore(CONCURRENCY)

    async with httpx.AsyncClient(transport=transport, base_url="http://bench") as client:

        async def one(i: int, record: bool) -> None:
            headers = {"Idempotency-Key": uuid.uuid4().hex}
            async with sem:
                start = time.perf_counter()
                response = await client.post("/pay", json={"amount": i}, headers=headers)
                elapsed = (time.perf_counter() - start) * 1000
            if response.status_code != 200:
                raise RuntimeError(f"Unexpected status code: {response.status_code}")
            if record:
                latencies.append(elapsed)

        await asyncio.gather(*(one(i, False) for i in range(WARMUP)))
        t0 = time.perf_counter()
        await asyncio.gather(*(one(i, True) for i in range(N)))
        total = time.perf_counter() - t0
    print(f"  throughput: {N / total:.0f} req/s")
    return latencies


def report(name: str, latencies: list[float]) -> None:
    q = statistics.quantiles(latencies, n=100)
    print(f"  p50 = {q[49]:.2f} ms, p95 = {q[94]:.2f} ms, p99 = {q[98]:.2f} ms")
    print(f"[{name}] done\n")


async def main() -> None:
    print(f"requests per config: {N}, concurrency: {CONCURRENCY}\n")

    print("[no middleware]")
    report("no middleware", await measure(make_app(None)))

    pool = await asyncpg.create_pool(DSN, min_size=5, max_size=20)
    if pool is None:
        raise RuntimeError("no pool")
    pg = PostgresStorage(pool)
    await pg.create_schema()
    await pool.execute("TRUNCATE idempotency_keys")
    print("[middleware + postgres]")
    report("postgres", await measure(make_app(pg)))
    await pool.close()

    client = aioredis.from_url(REDIS_URL)
    await client.flushdb()
    print("[middleware + redis]")
    report("redis", await measure(make_app(RedisStorage(client))))
    await client.aclose()


if __name__ == "__main__":
    asyncio.run(main())
