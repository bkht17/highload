"""Redis storage for leaderboards: one sorted set (ZSET) per game, window and period.

Every ZSET command used here is O(log N), which is why ranking does not need a SQL COUNT(*).
Writes come from the Kafka consumer (RedisProjection), a batch of matches at a time.
"""

from collections.abc import Sequence
from typing import NamedTuple

from redis.asyncio import Redis

from leaderboard.periods import Period


class BoardUpdate(NamedTuple):
    """A player's composite score for one leaderboard (game, window, period)."""

    game_id: str
    period: Period
    user_id: int
    composite: int


class StoredScore(NamedTuple):
    user_id: int
    composite: float


class RankPosition(NamedTuple):
    """Zero-based position in descending order plus the stored composite score."""

    index: int
    composite: float


class LeaderboardRepository:
    def __init__(self, redis: Redis) -> None:
        self._redis = redis

    @staticmethod
    def key(game_id: str, period: Period) -> str:
        return f"lb:{game_id}:{period.window.value}:{period.label}"

    async def raise_scores(self, updates: Sequence[BoardUpdate]) -> None:
        """ZADD GT for every update in one pipeline: one round trip for a whole batch.

        GT only replaces a member's score with a greater one, so applying the same update twice
        (Kafka redelivers after a consumer crash) or out of order changes nothing: the write is
        idempotent without remembering which events were processed. A key of a finished period
        expires on its own (EXPIRE NX keeps the first TTL).
        """
        async with self._redis.pipeline(transaction=False) as pipe:
            for update in updates:
                key = self.key(update.game_id, update.period)
                pipe.zadd(key, {str(update.user_id): update.composite}, gt=True)
                ttl = update.period.key_ttl
                if ttl is not None:
                    pipe.expire(key, ttl, nx=True)
            await pipe.execute()

    async def page(
        self, game_id: str, period: Period, offset: int, limit: int
    ) -> list[StoredScore]:
        rows = await self._redis.zrevrange(
            self.key(game_id, period), offset, offset + limit - 1, withscores=True
        )
        return [StoredScore(int(member), composite) for member, composite in rows]

    async def position(self, game_id: str, period: Period, user_id: int) -> RankPosition | None:
        """ZREVRANK ... WITHSCORE returns rank and score atomically (Redis 7.2+)."""
        found = await self._redis.zrevrank(self.key(game_id, period), str(user_id), withscore=True)
        if found is None:
            return None
        index, composite = found
        return RankPosition(index, composite)
