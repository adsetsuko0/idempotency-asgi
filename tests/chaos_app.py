import asyncio
import os

import asyncpg
from fastapi import FastAPI

from idempotency_asgi import IdempotencyMiddleware
from idempotency_asgi.postgres import PostgresStorage

DSN = os.environ.get("DATABASE_URL", "postgresql://idem:idem@localhost:5432/idem")
SLOW = os.environ.get("CHAOS_SLOW", "0") == "1"

app = FastAPI()


class LazyStorage:
    def __init__(self) -> None:
        self.inner: PostgresStorage | None = None

    async def _get(self) -> PostgresStorage:
        if self.inner is None:
            pool = await asyncpg.create_pool(DSN, min_size=1, max_size=5)
            if pool is None:
                raise RuntimeError("no pool")
            self.inner = PostgresStorage(pool)
            await self.inner.create_schema()
        return self.inner

    async def claim(self, *args, **kwargs):  # type: ignore[no-untyped-def]
        return await (await self._get()).claim(*args, **kwargs)

    async def complete(self, *args, **kwargs):  # type: ignore[no-untyped-def]
        return await (await self._get()).complete(*args, **kwargs)

    async def release(self, *args, **kwargs):  # type: ignore[no-untyped-def]
        return await (await self._get()).release(*args, **kwargs)


app.add_middleware(IdempotencyMiddleware, storage=LazyStorage(), lock_seconds=3)


@app.post("/work")
async def work() -> dict[str, str]:
    if SLOW:
        await asyncio.sleep(30)
    return {"done": "yes"}
