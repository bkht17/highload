"""PostgreSQL system of record: every accepted match and each player's best result per period.

Redis holds the rankings for fast reads; this is the durable copy they can be rebuilt from and
the source of a player's match history. Writes go to the primary (from the Kafka consumer, in
batches), reads to the replica (from the API).
"""

from collections.abc import Sequence
from datetime import date, datetime, timedelta
from typing import NamedTuple

from asyncpg import Pool

from leaderboard.domain import MatchRecord, ScoreSubmission
from leaderboard.scoring import BoardScore

# How far ahead daily partitions exist. The PostgreSQL writer creates them at start-up and
# PartitionMaintainer (partitions.py) moves the window forward every hour, so a week is headroom
# for failed attempts.
PARTITIONS_AHEAD = timedelta(days=7)
# Creating a month of partitions is DDL, far slower than the per-query budget of the pool.
PARTITION_DDL_TIMEOUT_SECONDS = 30.0

# One match per statement, as the service wrote it synchronously in SIS #3. Kept as the baseline
# of the batching measurement (bench/run_sis4_benchmark.py) and for the SIS #3 benchmark.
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

# A whole batch of matches from Kafka in one statement: one round trip, one transaction and one
# WAL flush for hundreds of matches. SIS #3 measured about 2 500 single-match statements per
# second on the primary; batching is what the SIS #1 peak of 60K/s needs before any sharding.
# Both parts are idempotent, so a batch redelivered after a consumer crash changes nothing:
# an event is stored once (ON CONFLICT DO NOTHING, also for duplicates inside the batch), and a
# best result only ever goes up, like ZADD GT. GROUP BY keeps one row per board, because an
# upsert may not touch the same row twice in one statement.
RECORD_MANY_SQL = """
WITH events AS (
    INSERT INTO score_events (game_id, match_id, user_id, score, played_at)
    SELECT * FROM unnest($1::text[], $2::text[], $3::bigint[], $4::bigint[], $5::timestamptz[])
    ON CONFLICT DO NOTHING
)
INSERT INTO best_scores AS best (game_id, time_window, period, user_id, composite)
SELECT game_id, time_window, period, user_id, max(composite)
FROM unnest($6::text[], $7::text[], $8::text[], $9::bigint[], $10::bigint[])
    AS board (game_id, time_window, period, user_id, composite)
GROUP BY game_id, time_window, period, user_id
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


class ScoredMatch(NamedTuple):
    """An accepted match with its composite score for every leaderboard it belongs to."""

    submission: ScoreSubmission
    scores: list[BoardScore]


class PostgresMatchHistory:
    def __init__(self, primary: Pool, replica: Pool) -> None:
        self._primary = primary
        self._replica = replica

    async def record_many(self, matches: Sequence["ScoredMatch"]) -> None:
        events = [match.submission for match in matches]
        boards = [
            (match.submission, period, composite)
            for match in matches
            for period, composite in match.scores
        ]
        await self._primary.execute(
            RECORD_MANY_SQL,
            [event.game_id for event in events],
            [event.match_id for event in events],
            [event.user_id for event in events],
            [event.score for event in events],
            [event.played_at for event in events],
            [event.game_id for event, _, _ in boards],
            [period.window.value for _, period, _ in boards],
            [period.label for _, period, _ in boards],
            [event.user_id for event, _, _ in boards],
            [composite for _, _, composite in boards],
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
