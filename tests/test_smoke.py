import httpx
from fastapi import FastAPI

from idempotency_asgi import IdempotencyMiddleware


async def test_passthrough() -> None:
    app = FastAPI()

    @app.post("/ping")
    async def ping() -> dict[str, str]:
        return {"msg": "pong"}

    app.add_middleware(IdempotencyMiddleware)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post("/ping")

    assert response.status_code == 200
    assert response.json() == {"msg": "pong"}
