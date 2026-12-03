from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Protocol


class ClaimStatus(Enum):
    ACQUIRED = "acquired"  # ключ новый (или перехвачен), можно выполнять обработчик
    REPLAY = "replay"  # запрос уже выполнен, есть сохранённый ответ
    IN_PROGRESS = "in_progress"  # another request with this key is still running
    MISMATCH = "mismatch"  # same key, but a different request


@dataclass(frozen=True, slots=True)
class StoredResponse:
    status: int
    headers: list[tuple[str, str]]
    body: bytes


@dataclass(frozen=True, slots=True)
class ClaimResult:
    status: ClaimStatus
    response: StoredResponse | None = None  # заполнено при REPLAY
    retry_after: int | None = None  # заполнено при IN_PROGRESS (секунды)


class Storage(Protocol):
    async def claim(
        self,
        scope: str,
        key: str,
        fingerprint: bytes,
        lock_seconds: int,
        ttl_seconds: int,
    ) -> ClaimResult: ...

    async def complete(self, scope: str, key: str, response: StoredResponse) -> None: ...

    async def release(self, scope: str, key: str) -> None: ...
