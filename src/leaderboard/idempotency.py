"""Idempotent score writes: deduplication by match_id and the leaderboard update in one step.

For every processed match we remember a fingerprint of its payload for a limited time. A retry
with the same key and payload is acknowledged without a second write; the same key with another
payload is a client bug and is rejected.

The check, the ZADDs and remembering the key run as one Lua script. Redis executes a script
atomically, so two concurrent copies of a request cannot both pass the check, and the whole
write costs one round trip instead of three (GET, ZADD pipeline, SET NX).
"""

from datetime import timedelta
from enum import StrEnum

from redis.asyncio import Redis

from leaderboard.periods import Period
from leaderboard.repository import LeaderboardRepository

# KEYS[1]   idempotency key
# KEYS[2..] one ZSET per window
# ARGV[1]   payload fingerprint, ARGV[2] its TTL in seconds, ARGV[3] the member (user_id)
# ARGV[4..] a composite score and a key TTL in seconds (0 = no TTL) for every ZSET, in KEYS order
WRITE_ONCE_SCRIPT = """
local known = redis.call('GET', KEYS[1])
if known then
  if known == ARGV[1] then return 'replayed' end
  return 'conflict'
end
for i = 2, #KEYS do
  local arg = 4 + (i - 2) * 2
  redis.call('ZADD', KEYS[i], 'GT', ARGV[arg], ARGV[3])
  local ttl = tonumber(ARGV[arg + 1])
  if ttl > 0 then redis.call('EXPIRE', KEYS[i], ttl, 'NX') end
end
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
return 'applied'
"""


class WriteOutcome(StrEnum):
    APPLIED = "applied"
    REPLAYED = "replayed"
    CONFLICT = "conflict"


class IdempotentScoreWriter:
    def __init__(self, redis: Redis, ttl: timedelta) -> None:
        self._write_once = redis.register_script(WRITE_ONCE_SCRIPT)
        self._ttl_seconds = int(ttl.total_seconds())

    async def write_once(
        self,
        idempotency_key: str,
        fingerprint: str,
        game_id: str,
        user_id: int,
        scores: list[tuple[Period, int]],
    ) -> WriteOutcome:
        """Writes the scores with ZADD GT unless the key was already used.

        ZADD GT only replaces a member's score with a greater one, so even a duplicate that
        outlives the idempotency key's TTL cannot lower a player's best result.
        """
        keys = [f"idem:{idempotency_key}"]
        args: list[str | int] = [fingerprint, self._ttl_seconds, user_id]
        for period, composite in scores:
            keys.append(LeaderboardRepository.key(game_id, period))
            ttl = period.key_ttl
            args += [composite, int(ttl.total_seconds()) if ttl is not None else 0]
        return WriteOutcome(await self._write_once(keys=keys, args=args))
