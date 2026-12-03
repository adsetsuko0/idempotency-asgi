import asyncio

import httpx
from fastapi import FastAPI

from idempotency_asgi import IdempotencyMiddleware
from idempotency_asgi.postgres import PostgresStorage

H = {"Idempotency-Key": "key-1"}


def make_app(storage: PostgresStorage, calls: list[int], delay: float = 0) -> FastAPI:
    app = FastAPI()

    @app.post("/payments")
    async def pay(payload: dict[str, int]) -> dict[str, int]:
        calls.append(1)
        if delay:
            await asyncio.sleep(delay)
        return {"charged": payload["amount"], "n": len(calls)}

    app.add_middleware(IdempotencyMiddleware, storage=storage)
    return app


def client_for(app: FastAPI) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


async def test_replay_does_not_call_handler_twice(storage: PostgresStorage) -> None:
    calls: list[int] = []
    async with client_for(make_app(storage, calls)) as c:
        first = await c.post("/payments", json={"amount": 100}, headers=H)
        second = await c.post("/payments", json={"amount": 100}, headers=H)

    assert first.status_code == second.status_code == 200
    assert first.json() == second.json()
    assert len(calls) == 1
    assert second.headers["idempotency-replayed"] == "true"
    assert "idempotency-replayed" not in first.headers


async def test_different_body_returns_422(storage: PostgresStorage) -> None:
    calls: list[int] = []
    async with client_for(make_app(storage, calls)) as c:
        await c.post("/payments", json={"amount": 100}, headers=H)
        second = await c.post("/payments", json={"amount": 999}, headers=H)

    assert second.status_code == 422
    assert len(calls) == 1


async def test_concurrent_request_gets_409(storage: PostgresStorage) -> None:
    calls: list[int] = []
    async with client_for(make_app(storage, calls, delay=0.5)) as c:
        first, second = await asyncio.gather(
            c.post("/payments", json={"amount": 100}, headers=H),
            c.post("/payments", json={"amount": 100}, headers=H),
        )

    statuses = sorted([first.status_code, second.status_code])
    assert statuses == [200, 409]
    assert len(calls) == 1


async def test_fifty_parallel_requests_run_handler_once(storage: PostgresStorage) -> None:
    calls: list[int] = []
    async with client_for(make_app(storage, calls, delay=0.3)) as c:
        responses = await asyncio.gather(
            *(c.post("/payments", json={"amount": 100}, headers=H) for _ in range(50))
        )

    assert len(calls) == 1
    assert sum(r.status_code == 200 for r in responses) == 1
    assert all(r.status_code in (200, 409) for r in responses)


async def test_5xx_releases_key_so_client_can_retry(storage: PostgresStorage) -> None:
    app = FastAPI()
    attempts: list[int] = []

    @app.post("/flaky")
    async def flaky() -> dict[str, str]:
        attempts.append(1)
        if len(attempts) == 1:
            raise RuntimeError("boom")
        return {"ok": "yes"}

    app.add_middleware(IdempotencyMiddleware, storage=storage)
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        first = await c.post("/flaky", headers=H)
        second = await c.post("/flaky", headers=H)

    assert first.status_code == 500
    assert second.status_code == 200
    assert len(attempts) == 2


async def test_require_key_returns_400(storage: PostgresStorage) -> None:
    app = FastAPI()

    @app.post("/x")
    async def x() -> dict[str, str]:
        return {}

    app.add_middleware(IdempotencyMiddleware, storage=storage, require_key=True)
    async with client_for(app) as c:
        response = await c.post("/x")
    assert response.status_code == 400
