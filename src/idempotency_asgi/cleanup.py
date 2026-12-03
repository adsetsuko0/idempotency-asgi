from __future__ import annotations

import asyncio
import contextlib
import logging
from typing import Protocol

logger = logging.getLogger("idempotency_asgi")


class Purgeable(Protocol):
    async def purge_expired(self) -> int: ...


async def run_cleanup_loop(storage: Purgeable, interval_seconds: float = 300) -> None:
    """Periodically delete expired keys until cancelled."""
    while True:
        try:
            deleted = await storage.purge_expired()
            if deleted:
                logger.info("purged %d expired idempotency keys", deleted)
        except asyncio.CancelledError:
            raise
        except Exception:
            # Ошибка чистки не должна ронять приложение.
            logger.exception("idempotency cleanup failed")
        await asyncio.sleep(interval_seconds)


@contextlib.asynccontextmanager
async def cleanup_task(storage: Purgeable, interval_seconds: float = 300):  # type: ignore[no-untyped-def]
    """Run the cleanup loop in the background for the duration of the context."""
    task = asyncio.create_task(run_cleanup_loop(storage, interval_seconds))
    try:
        yield
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
