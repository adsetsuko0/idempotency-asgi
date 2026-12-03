import asyncio
import hashlib
import os
from typing import Any

import asyncpg
from hypothesis import HealthCheck, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, rule

from idempotency_asgi.postgres import PostgresStorage
from idempotency_asgi.storage import ClaimStatus, StoredResponse

DSN = os.environ.get("DATABASE_URL", "postgresql://idem:idem@localhost:5432/idem")

scopes = st.sampled_from(["u1", "u2"])
keys = st.sampled_from(["k1", "k2"])
bodies = st.sampled_from([b"a", b"b"])


def fp(body: bytes) -> bytes:
    return hashlib.sha256(body).digest()


class IdempotencyMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)
        self.pool = self.run(
            asyncpg.create_pool(
                DSN,
                min_size=1,
                max_size=5,
                loop=self.loop,
            )
        )
        self.storage = PostgresStorage(self.pool)
        self.run(self.storage.create_schema())
        self.run(self.pool.execute("TRUNCATE idempotency_keys"))
        # модель: (scope, key) -> {"fp": bytes, "state": str, "response": StoredResponse | None}
        self.model: dict[tuple[str, str], dict[str, Any]] = {}

    def run(self, coro: Any) -> Any:
        return self.loop.run_until_complete(coro)

    @rule(scope=scopes, key=keys, body=bodies)
    def claim(self, scope: str, key: str, body: bytes) -> None:
        result = self.run(self.storage.claim(scope, key, fp(body), 300, 3600))
        entry = self.model.get((scope, key))

        if entry is None:
            assert result.status is ClaimStatus.ACQUIRED
            self.model[(scope, key)] = {"fp": fp(body), "state": "in_progress", "response": None}
        elif entry["fp"] != fp(body):
            assert result.status is ClaimStatus.MISMATCH
        elif entry["state"] == "completed":
            assert result.status is ClaimStatus.REPLAY
            assert result.response == entry["response"]
        else:
            assert result.status is ClaimStatus.IN_PROGRESS

    @rule(scope=scopes, key=keys)
    def complete(self, scope: str, key: str) -> None:
        entry = self.model.get((scope, key))
        if entry is None or entry["state"] != "in_progress":
            return
        response = StoredResponse(200, [("content-type", "text/plain")], b"ok")
        self.run(self.storage.complete(scope, key, response))
        entry["state"] = "completed"
        entry["response"] = response

    @rule(scope=scopes, key=keys)
    def release(self, scope: str, key: str) -> None:
        self.run(self.storage.release(scope, key))
        entry = self.model.get((scope, key))
        if entry is not None and entry["state"] == "in_progress":
            del self.model[(scope, key)]

    @invariant()
    def table_matches_model(self) -> None:
        rows = self.run(self.pool.fetch("SELECT scope, key, state FROM idempotency_keys"))
        actual = {(r["scope"], r["key"]): r["state"] for r in rows}
        expected = {k: v["state"] for k, v in self.model.items()}
        assert actual == expected

    def teardown(self) -> None:
        self.run(self.pool.close())
        self.loop.close()


IdempotencyMachine.TestCase.settings = settings(
    max_examples=40,
    stateful_step_count=30,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow],
)
TestIdempotencyMachine = IdempotencyMachine.TestCase
