"""Deduplication by match_id on the write path, before a match is published to Kafka.

For every accepted match we remember a fingerprint of its payload for a limited time. A retry
with the same key and payload is a replay; the same key with another payload is a client bug and
is rejected before it reaches Kafka, so both projections (Redis and PostgreSQL) only ever see one
payload per match.

The check and the claim run as one Lua script: Redis executes a script atomically, so two
concurrent copies of a request cannot both find the key free. In SIS #2 the same script also ran
the ZADDs; since SIS #4 the leaderboard is updated by the Kafka consumer, so only the claim is left.
"""

from datetime import timedelta
from enum import StrEnum

from redis.asyncio import Redis

# KEYS[1] idempotency key; ARGV[1] payload fingerprint, ARGV[2] its TTL in seconds
CLAIM_SCRIPT = """
local known = redis.call('GET', KEYS[1])
if known then
  if known == ARGV[1] then return 'replayed' end
  return 'conflict'
end
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
return 'applied'
"""


class WriteOutcome(StrEnum):
    APPLIED = "applied"
    REPLAYED = "replayed"
    CONFLICT = "conflict"


class IdempotencyGuard:
    def __init__(self, redis: Redis, ttl: timedelta) -> None:
        self._claim = redis.register_script(CLAIM_SCRIPT)
        self._ttl_seconds = int(ttl.total_seconds())

    async def claim(self, idempotency_key: str, fingerprint: str) -> WriteOutcome:
        """APPLIED the first time a key is seen, REPLAYED for the same payload again, CONFLICT
        for another payload under a used key."""
        outcome = await self._claim(
            keys=[f"idem:{idempotency_key}"], args=[fingerprint, self._ttl_seconds]
        )
        return WriteOutcome(outcome)
