import asyncio
import hashlib

from idempotency_asgi.postgres import PostgresStorage
from idempotency_asgi.storage import ClaimStatus, StoredResponse

FP = hashlib.sha256(b"request-1").digest()
OTHER_FP = hashlib.sha256(b"request-2").digest()


async def test_new_key_is_acquired(storage: PostgresStorage) -> None:
    result = await storage.claim("u1", "k1", FP, 30, 3600)
    assert result.status is ClaimStatus.ACQUIRED


async def test_second_claim_while_in_progress(storage: PostgresStorage) -> None:
    await storage.claim("u1", "k1", FP, 30, 3600)
    result = await storage.claim("u1", "k1", FP, 30, 3600)
    assert result.status is ClaimStatus.IN_PROGRESS
    assert result.retry_after is not None


async def test_replay_after_complete(storage: PostgresStorage) -> None:
    await storage.claim("u1", "k1", FP, 30, 3600)
    stored = StoredResponse(201, [("content-type", "application/json")], b'{"ok":true}')
    await storage.complete("u1", "k1", stored)

    result = await storage.claim("u1", "k1", FP, 30, 3600)
    assert result.status is ClaimStatus.REPLAY
    assert result.response == stored


async def test_different_fingerprint_is_mismatch(storage: PostgresStorage) -> None:
    await storage.claim("u1", "k1", FP, 30, 3600)
    result = await storage.claim("u1", "k1", OTHER_FP, 30, 3600)
    assert result.status is ClaimStatus.MISMATCH


async def test_scopes_are_isolated(storage: PostgresStorage) -> None:
    await storage.claim("u1", "k1", FP, 30, 3600)
    result = await storage.claim("u2", "k1", FP, 30, 3600)
    assert result.status is ClaimStatus.ACQUIRED


async def test_expired_lock_can_be_taken_over(storage: PostgresStorage) -> None:
    await storage.claim("u1", "k1", FP, 1, 3600)  # замок на 1 секунду
    await asyncio.sleep(1.5)
    result = await storage.claim("u1", "k1", FP, 30, 3600)
    assert result.status is ClaimStatus.ACQUIRED


async def test_concurrent_claims_only_one_wins(storage: PostgresStorage) -> None:
    results = await asyncio.gather(*(storage.claim("u1", "race", FP, 30, 3600) for _ in range(50)))
    acquired = [r for r in results if r.status is ClaimStatus.ACQUIRED]
    others = [r for r in results if r.status is not ClaimStatus.ACQUIRED]
    assert len(acquired) == 1
    assert all(r.status is ClaimStatus.IN_PROGRESS for r in others)
