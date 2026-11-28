"""PostgreSQL system of record: every accepted match and each player's best result per period.

Redis holds the rankings for fast reads; this is the durable copy they can be rebuilt from and
the source of a player's match history. Writes go to the primary, reads to the replica.
"""

from datetime import date, datetime, timedelta

from asyncpg import Pool

from leaderboard.domain import MatchRecord, ScoreSubmission
from leaderboard.periods import Period

# How far ahead daily partitions exist. Start-up creates them and PartitionMaintainer
# (partitions.py) moves the window forward every hour, so a week is headroom for failed attempts.
PARTITIONS_AHEAD = timedelta(days=7)
# Creating a month of partitions is DDL, far slower than the per-query budget of the pool.
PARTITION_DDL_TIMEOUT_SECONDS = 30.0

# One statement, so one round trip and one transaction. The match is stored once
# (ON CONFLICT DO NOTHING) and each best result only ever goes up, like ZADD GT in Redis:
# repeating the statement for the same match changes nothing.
RECORD_SQL = """
WITH event AS (
    INSERT INTO score_events (game_id, match_id, user_id, score, played_at)
    VALUES ($1, $2, $3, $4, $5)
    ON CONFLICT DO NOTHING
)
INSERT INTO best_scores AS best (game_id, time_window, period, user_id, composite)
SELECT $1, board.time_window, board.period, $3, board.composite
FROM unnest($6::text[], $7::text[], $8::bigint[]) AS board (time_window, period, composite)
ON CONFLICT (game_id, time_window, period, user_id)
DO UPDATE SET composite = EXCLUDED.composite
WHERE best.composite < EXCLUDED.composite
"""

# Served by score_events_player_history_idx in each partition. Both bounds on played_at matter:
# the lower one skips the partitions older than the history window, the upper one the empty
# partitions created ahead. Without it, every future partition is probed for the merge.
RECENT_SQL = """
SELECT match_id, score, played_at
FROM score_events
WHERE game_id = $1 AND user_id = $2 AND played_at >= $3 AND played_at < $4
ORDER BY played_at DESC
LIMIT $5
"""


class PostgresMatchHistory:
    def __init__(self, primary: Pool, replica: Pool) -> None:
        self._primary = primary
        self._replica = replica

    async def record(self, submission: ScoreSubmission, scores: list[tuple[Period, int]]) -> None:
        await self._primary.execute(
            RECORD_SQL,
            submission.game_id,
            submission.match_id,
            submission.user_id,
            submission.score,
            submission.played_at,
            [period.window.value for period, _ in scores],
            [period.label for period, _ in scores],
            [composite for _, composite in scores],
        )

    async def recent(
        self, game_id: str, user_id: int, since: datetime, until: datetime, limit: int
    ) -> list[MatchRecord]:
        rows = await self._replica.fetch(RECENT_SQL, game_id, user_id, since, until, limit)
        return [MatchRecord(row["match_id"], row["score"], row["played_at"]) for row in rows]

    async def ensure_partitions(self, first_day: date, last_day: date) -> None:
        await self._primary.execute(
            "SELECT ensure_score_partitions($1, $2)",
            first_day,
            last_day,
            timeout=PARTITION_DDL_TIMEOUT_SECONDS,
        )
