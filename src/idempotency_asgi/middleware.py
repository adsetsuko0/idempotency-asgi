from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass, field
from urllib.parse import parse_qsl

from idempotency_asgi._types import ASGIApp, Message, Receive, Scope, Send
from idempotency_asgi.storage import ClaimStatus, Storage, StoredResponse

HEADER_NAME = b"idempotency-key"
SENSITIVE_HEADERS = frozenset({"authorization", "set-cookie", "proxy-authenticate", "cookie"})
UNSAFE_METHODS = frozenset({"POST", "PATCH"})

ScopeGetter = Callable[[Scope], str]


def _default_scope_getter(scope: Scope) -> str:
    return "global"


@dataclass
class _Capture:
    """Что мы запомнили из ответа приложения."""

    start: Message | None = None
    held: Message | None = None  # последнее сообщение, отправим после сохранения
    chunks: list[bytes] = field(default_factory=list)
    size: int = 0
    storable: bool = True


class IdempotencyMiddleware:
    """Pure ASGI middleware that makes POST/PATCH requests idempotent."""

    def __init__(
        self,
        app: ASGIApp,
        storage: Storage,
        *,
        scope_getter: ScopeGetter = _default_scope_getter,
        lock_seconds: int = 30,
        ttl_seconds: int = 24 * 3600,
        max_body_bytes: int = 1_000_000,
        max_response_bytes: int = 1_000_000,
        require_key: bool = False,
    ) -> None:
        self.app = app
        self.storage = storage
        self.scope_getter = scope_getter
        self.lock_seconds = lock_seconds
        self.ttl_seconds = ttl_seconds
        self.max_body_bytes = max_body_bytes
        self.max_response_bytes = max_response_bytes
        self.require_key = require_key

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["method"] not in UNSAFE_METHODS:
            await self.app(scope, receive, send)
            return

        key = _get_header(scope, HEADER_NAME)
        if key is None:
            if self.require_key:
                await _send_json(send, 400, {"detail": "Idempotency-Key header is required"})
            else:
                await self.app(scope, receive, send)
            return

        body = await _read_body(receive, self.max_body_bytes)
        if body is None:
            await _send_json(send, 413, {"detail": "Request body too large"})
            return

        fingerprint = _fingerprint(scope, body)
        owner = self.scope_getter(scope)

        result = await self.storage.claim(
            owner, key, fingerprint, self.lock_seconds, self.ttl_seconds
        )

        if result.status is ClaimStatus.REPLAY and result.response is not None:
            await _send_stored(send, result.response)
            return
        if result.status is ClaimStatus.IN_PROGRESS:
            await _send_json(
                send,
                409,
                {"detail": "A request with this Idempotency-Key is still in progress"},
                extra_headers=[(b"retry-after", str(result.retry_after or 1).encode())],
            )
            return
        if result.status is ClaimStatus.MISMATCH:
            await _send_json(
                send,
                422,
                {"detail": "Idempotency-Key was already used with a different request"},
            )
            return

        await self._run_and_store(scope, receive, send, owner, key, body)

    async def _run_and_store(
        self, scope: Scope, receive: Receive, send: Send, owner: str, key: str, body: bytes
    ) -> None:
        replayed = False

        async def replay_receive() -> Message:
            nonlocal replayed
            if not replayed:
                replayed = True
                return {"type": "http.request", "body": body, "more_body": False}
            return await receive()

        cap = _Capture()

        async def capture_send(message: Message) -> None:
            if message["type"] == "http.response.start":
                cap.start = message
            elif message["type"] == "http.response.body":
                chunk = message.get("body", b"")
                more = message.get("more_body", False)
                cap.size += len(chunk)
                if more or cap.size > self.max_response_bytes:
                    cap.storable = False  # стрим или слишком большой ответ
                    cap.chunks.clear()
                elif cap.storable:
                    cap.chunks.append(chunk)
                if not more:
                    cap.held = message  # отправим после сохранения
                    return
            await send(message)

        try:
            await self.app(scope, replay_receive, capture_send)
        except BaseException:
            await self.storage.release(owner, key)
            raise

        start = cap.start
        if start is not None and cap.storable and int(start["status"]) < 500:
            headers = [
                (k.decode("latin-1"), v.decode("latin-1"))
                for k, v in start.get("headers", [])
                if k.decode("latin-1").lower() not in SENSITIVE_HEADERS
            ]
            stored = StoredResponse(int(start["status"]), headers, b"".join(cap.chunks))
            try:
                await self.storage.complete(owner, key, stored)
            except Exception:
                # Действие уже выполнено: клиент должен получить ответ в любом случае.
                with suppress(Exception):
                    await self.storage.release(owner, key)
        else:
            # 5xx, стрим, слишком большой ответ или ответа нет: не сохраняем.
            await self.storage.release(owner, key)

        if cap.held is not None:
            await send(cap.held)


def _get_header(scope: Scope, name: bytes) -> str | None:
    for k, v in scope.get("headers", []):
        if k.lower() == name:
            return str(v.decode("latin-1"))
    return None


async def _read_body(receive: Receive, limit: int) -> bytes | None:
    chunks: list[bytes] = []
    size = 0
    while True:
        message = await receive()
        if message["type"] != "http.request":
            return b"".join(chunks)
        chunk = message.get("body", b"")
        size += len(chunk)
        if size > limit:
            return None
        chunks.append(chunk)
        if not message.get("more_body", False):
            return b"".join(chunks)


def _fingerprint(scope: Scope, body: bytes) -> bytes:
    query = sorted(parse_qsl(scope.get("query_string", b"").decode("latin-1")))
    parts = [scope["method"], scope["path"], json.dumps(query), ""]
    h = hashlib.sha256()
    h.update("\n".join(parts).encode())
    h.update(body)
    return h.digest()


async def _send_stored(send: Send, response: StoredResponse) -> None:
    headers = [(k.encode("latin-1"), v.encode("latin-1")) for k, v in response.headers]
    headers = [(k, v) for k, v in headers if k.lower() != b"content-length"]
    headers.append((b"content-length", str(len(response.body)).encode()))
    headers.append((b"idempotency-replayed", b"true"))
    await send({"type": "http.response.start", "status": response.status, "headers": headers})
    await send({"type": "http.response.body", "body": response.body})


async def _send_json(
    send: Send,
    status: int,
    payload: dict[str, str],
    extra_headers: list[tuple[bytes, bytes]] | None = None,
) -> None:
    body = json.dumps(payload).encode()
    headers = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode()),
        *(extra_headers or []),
    ]
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": body})
