"""Idempotency keys for score submissions.

For every processed match we remember a fingerprint of its payload for a limited time. A retry
with the same key and payload is acknowledged without a second write; the same key with another
payload is a client bug and is rejected.
"""

from datetime import timedelta

from redis.asyncio import Redis


class IdempotencyStore:
    def __init__(self, redis: Redis, ttl: timedelta) -> None:
        self._redis = redis
        self._ttl = ttl

    async def find(self, key: str) -> str | None:
        """Returns the fingerprint stored for the key, or None for a new key."""
        return await self._redis.get(self._redis_key(key))

    async def remember(self, key: str, fingerprint: str) -> bool:
        """SET NX: stores the fingerprint only if the key is new. False means someone was first."""
        stored = await self._redis.set(self._redis_key(key), fingerprint, nx=True, ex=self._ttl)
        return bool(stored)

    @staticmethod
    def _redis_key(key: str) -> str:
        return f"idem:{key}"
