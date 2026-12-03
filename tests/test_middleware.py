import asyncio
from collections.abc import AsyncIterator

import httpx
from fastapi import FastAPI
from fastapi.responses import JSONResponse, StreamingResponse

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


async def test_streaming_response_is_not_stored(storage: PostgresStorage) -> None:
    app = FastAPI()
    calls: list[int] = []

    @app.post("/stream")
    async def stream() -> StreamingResponse:
        calls.append(1)

        async def gen() -> AsyncIterator[bytes]:
            yield b"a"
            yield b"b"

        return StreamingResponse(gen())

    app.add_middleware(IdempotencyMiddleware, storage=storage)
    async with client_for(app) as c:
        first = await c.post("/stream", headers=H)
        second = await c.post("/stream", headers=H)

    assert first.content == second.content == b"ab"
    assert len(calls) == 2  # стрим не повторяется из хранилища
    assert "idempotency-replayed" not in second.headers


async def test_oversized_response_is_not_stored(storage: PostgresStorage) -> None:
    app = FastAPI()
    calls: list[int] = []

    @app.post("/big")
    async def big() -> dict[str, str]:
        calls.append(1)
        return {"data": "x" * 100}

    app.add_middleware(IdempotencyMiddleware, storage=storage, max_response_bytes=50)
    async with client_for(app) as c:
        first = await c.post("/big", headers=H)
        second = await c.post("/big", headers=H)

    assert first.status_code == second.status_code == 200
    assert len(calls) == 2
    assert "idempotency-replayed" not in second.headers


async def test_oversized_request_returns_413(storage: PostgresStorage) -> None:
    calls: list[int] = []
    app = FastAPI()

    @app.post("/payments")
    async def pay(payload: dict[str, int]) -> dict[str, int]:
        calls.append(1)
        return payload

    app.add_middleware(IdempotencyMiddleware, storage=storage, max_body_bytes=10)
    async with client_for(app) as c:
        response = await c.post("/payments", json={"amount": 100000000000}, headers=H)

    assert response.status_code == 413
    assert calls == []


async def test_sensitive_headers_are_not_replayed(storage: PostgresStorage) -> None:
    app = FastAPI()

    @app.post("/login")
    async def login() -> JSONResponse:
        response = JSONResponse({"ok": True})
        response.set_cookie("session", "secret")
        return response

    app.add_middleware(IdempotencyMiddleware, storage=storage)
    async with client_for(app) as c:
        first = await c.post("/login", headers=H)
        second = await c.post("/login", headers=H)

    assert "set-cookie" in first.headers
    assert second.headers["idempotency-replayed"] == "true"
    assert "set-cookie" not in second.headers


async def test_expired_lock_is_taken_over_after_crash(storage: PostgresStorage) -> None:
    app = FastAPI()
    calls: list[int] = []

    @app.post("/payments")
    async def pay(payload: dict[str, int]) -> dict[str, int]:
        calls.append(1)
        if len(calls) == 1:
            await asyncio.sleep(10)  # первый "процесс" зависает
        return {"charged": payload["amount"], "n": len(calls)}

    app.add_middleware(IdempotencyMiddleware, storage=storage, lock_seconds=1)

    async with client_for(app) as c:
        hung = asyncio.create_task(c.post("/payments", json={"amount": 100}, headers=H))
        await asyncio.sleep(0.3)

        # замок ещё действует: повтор получает 409
        busy = await c.post("/payments", json={"amount": 100}, headers=H)
        assert busy.status_code == 409
        assert "retry-after" in busy.headers

        # замок истёк: следующий запрос перехватывает ключ
        await asyncio.sleep(1.2)
        taken = await c.post("/payments", json={"amount": 100}, headers=H)
        hung.cancel()

    assert taken.status_code == 200
    assert taken.json()["n"] == 2
    assert len(calls) == 2
