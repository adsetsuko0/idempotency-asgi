import asyncio
import os
import subprocess
import sys

import asyncpg
import httpx
import pytest

DSN = os.environ.get("DATABASE_URL", "postgresql://idem:idem@localhost:5432/idem")
PORT = 8765
URL = f"http://127.0.0.1:{PORT}/work"
H = {"Idempotency-Key": "chaos-1"}


def start_server(slow: bool) -> subprocess.Popen[bytes]:
    env = {**os.environ, "CHAOS_SLOW": "1" if slow else "0", "DATABASE_URL": DSN}
    return subprocess.Popen(  # noqa: S603
        [sys.executable, "-m", "uvicorn", "tests.chaos_app:app", "--port", str(PORT)],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


async def wait_ready() -> None:
    async with httpx.AsyncClient() as c:
        for _ in range(50):
            try:
                await c.get(f"http://127.0.0.1:{PORT}/docs")
                return
            except httpx.TransportError:
                await asyncio.sleep(0.2)
    raise RuntimeError("server did not start")


@pytest.mark.chaos
async def test_key_recovers_after_process_is_killed() -> None:
    conn = await asyncpg.connect(DSN)
    await conn.execute("DROP TABLE IF EXISTS idempotency_keys")
    await conn.close()

    slow = start_server(slow=True)
    try:
        await wait_ready()
        async with httpx.AsyncClient(timeout=30) as c:
            pending = asyncio.create_task(c.post(URL, headers=H))
            await asyncio.sleep(1)
            slow.kill()  # жёсткая смерть без finally и release
            slow.wait()
            with pytest.raises(httpx.TransportError):
                await pending
    finally:
        if slow.poll() is None:
            slow.kill()

    fast = start_server(slow=False)
    try:
        await wait_ready()
        async with httpx.AsyncClient(timeout=30) as c:
            busy = await c.post(URL, headers=H)
            assert busy.status_code == 409  # замок мёртвого процесса ещё действует

            await asyncio.sleep(3.5)  # lock_seconds=3 истекло
            recovered = await c.post(URL, headers=H)
            assert recovered.status_code == 200
            assert recovered.json() == {"done": "yes"}

            replay = await c.post(URL, headers=H)
            assert replay.headers["idempotency-replayed"] == "true"
    finally:
        fast.kill()
        fast.wait()
