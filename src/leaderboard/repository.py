"""Redis storage for leaderboards: one sorted set (ZSET) per game, window and period.

Every ZSET command used here is O(log N), which is why ranking does not need a SQL COUNT(*).
"""

from typing import NamedTuple

from redis.asyncio import Redis

from leaderboard.periods import Period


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

    async def save_best(self, game_id: str, user_id: int, scores: list[tuple[Period, int]]) -> None:
        """Writes the score into every window in one round trip.

        ZADD GT only replaces a member's score with a greater one, so repeating the same
        event (a retry, a duplicate delivery) changes nothing: the write is idempotent.
        """
        pipeline = self._redis.pipeline(transaction=False)
        for period, composite in scores:
            key = self.key(game_id, period)
            pipeline.zadd(key, {str(user_id): composite}, gt=True)
            if period.key_ttl is not None:
                pipeline.expire(key, period.key_ttl, nx=True)
        await pipeline.execute()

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
