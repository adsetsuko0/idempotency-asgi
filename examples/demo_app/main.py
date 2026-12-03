import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Request
from pydantic import BaseModel

from idempotency_asgi import IdempotencyMiddleware
from idempotency_asgi.cleanup import cleanup_task
from idempotency_asgi.postgres import PostgresStorage

DSN = os.environ.get("DATABASE_URL", "postgresql://idem:idem@localhost:5432/idem")

charges: list[dict[str, int | str]] = []  # имитация таблицы платежей


class PaymentIn(BaseModel):
    user_id: str
    amount: int


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=10)
    if pool is None:
        raise RuntimeError("could not create connection pool")
    storage = PostgresStorage(pool)
    await storage.create_schema()
    app.state.storage = storage
    async with cleanup_task(storage, interval_seconds=300):
        yield
    await pool.close()


app = FastAPI(title="Idempotency demo", lifespan=lifespan)


class LazyStorage:
    """Proxy: the storage is created in lifespan, but middleware is built earlier.

    It fetches the real storage from app.state at request time.
    """

    def __init__(self, app: FastAPI) -> None:
        self._app = app

    def _s(self) -> PostgresStorage:
        storage: PostgresStorage = self._app.state.storage
        return storage

    async def claim(self, *args, **kwargs):  # type: ignore[no-untyped-def]
        return await self._s().claim(*args, **kwargs)

    async def complete(self, *args, **kwargs):  # type: ignore[no-untyped-def]
        return await self._s().complete(*args, **kwargs)

    async def release(self, *args, **kwargs):  # type: ignore[no-untyped-def]
        return await self._s().release(*args, **kwargs)


def scope_from_header(scope) -> str:  # type: ignore[no-untyped-def]
    for k, v in scope.get("headers", []):
        if k == b"x-user-id":
            return str(v.decode("latin-1"))
    return "anonymous"


app.add_middleware(
    IdempotencyMiddleware,
    storage=LazyStorage(app),
    scope_getter=scope_from_header,
)


@app.post("/payments", status_code=201)
async def create_payment(payment: PaymentIn) -> dict[str, int | str]:
    charge: dict[str, int | str] = {
        "id": len(charges) + 1,
        "user_id": payment.user_id,
        "amount": payment.amount,
    }
    charges.append(charge)
    return charge


@app.get("/charges")
async def list_charges() -> list[dict[str, int | str]]:
    return charges


@app.get("/")
async def root(request: Request) -> dict[str, str]:
    return {"hint": "POST /payments with Idempotency-Key and X-User-Id headers"}
