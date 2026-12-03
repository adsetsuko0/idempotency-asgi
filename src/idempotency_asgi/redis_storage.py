from __future__ import annotations

import json
from typing import Any

from idempotency_asgi.storage import ClaimResult, ClaimStatus, StoredResponse

# KEYS[1] = ключ хэша
# ARGV[1] = fingerprint (hex), ARGV[2] = lock_seconds, ARGV[3] = ttl_seconds
# Возвращает {код, retry_after}:
# 1 = ACQUIRED, 2 = REPLAY, 3 = IN_PROGRESS, 4 = MISMATCH
CLAIM_LUA = """
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local lock = tonumber(ARGV[2])
local ttl = tonumber(ARGV[3])

if redis.call('EXISTS', KEYS[1]) == 0 then
    redis.call('HSET', KEYS[1], 'fp', ARGV[1], 'state', 'in_progress',
               'locked_until', tostring(now + lock))
    redis.call('EXPIRE', KEYS[1], ttl)
    return {1, 0}
end

local fp = redis.call('HGET', KEYS[1], 'fp')
if fp ~= ARGV[1] then
    return {4, 0}
end

local state = redis.call('HGET', KEYS[1], 'state')
if state == 'completed' then
    return {2, 0}
end

local locked_until = tonumber(redis.call('HGET', KEYS[1], 'locked_until'))
if locked_until > now then
    return {3, math.max(1, math.ceil(locked_until - now))}
end

redis.call('HSET', KEYS[1], 'locked_until', tostring(now + lock))
return {1, 0}
"""

COMPLETE_LUA = """
if redis.call('EXISTS', KEYS[1]) == 0 then
    return 0
end
redis.call('HSET', KEYS[1], 'state', 'completed', 'response', ARGV[1])
return 1
"""

RELEASE_LUA = """
if redis.call('HGET', KEYS[1], 'state') == 'in_progress' then
    return redis.call('DEL', KEYS[1])
end
return 0
"""


class RedisStorage:
    def __init__(self, client: Any, prefix: str = "idem") -> None:
        self._r = client
        self._prefix = prefix
        self._claim = client.register_script(CLAIM_LUA)
        self._complete = client.register_script(COMPLETE_LUA)
        self._release = client.register_script(RELEASE_LUA)

    def _key(self, scope: str, key: str) -> str:
        # Длина scope в префиксе исключает путаницу между ("a:b", "c") и ("a", "b:c").
        return f"{self._prefix}:{len(scope)}:{scope}:{key}"

    async def claim(
        self,
        scope: str,
        key: str,
        fingerprint: bytes,
        lock_seconds: int,
        ttl_seconds: int,
    ) -> ClaimResult:
        code, retry_after = await self._claim(
            keys=[self._key(scope, key)],
            args=[fingerprint.hex(), lock_seconds, ttl_seconds],
        )
        if code == 1:
            return ClaimResult(ClaimStatus.ACQUIRED)
        if code == 2:
            raw = await self._r.hget(self._key(scope, key), "response")
            if raw is None:
                # Запись исчезла (TTL) между скриптом и чтением: пробуем заново.
                return await self.claim(scope, key, fingerprint, lock_seconds, ttl_seconds)
            data = json.loads(raw)
            response = StoredResponse(
                status=data["status"],
                headers=[(k, v) for k, v in data["headers"]],
                body=bytes.fromhex(data["body"]),
            )
            return ClaimResult(ClaimStatus.REPLAY, response=response)
        if code == 3:
            return ClaimResult(ClaimStatus.IN_PROGRESS, retry_after=int(retry_after))
        return ClaimResult(ClaimStatus.MISMATCH)

    async def complete(self, scope: str, key: str, response: StoredResponse) -> None:
        payload = json.dumps(
            {
                "status": response.status,
                "headers": response.headers,
                "body": response.body.hex(),
            }
        )
        await self._complete(keys=[self._key(scope, key)], args=[payload])

    async def release(self, scope: str, key: str) -> None:
        await self._release(keys=[self._key(scope, key)])
