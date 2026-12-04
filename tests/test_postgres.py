"""The SQL of the PostgreSQL adapters, run against a real server (`make test-pg`).

Skipped unless TEST_DATABASE_URL points at a database with db/schema.sql applied. Every test
works in a game of its own, so the tests can share one database.
"""

import json
import os
import uuid
from collections.abc import AsyncIterator
from datetime import date, timedelta

import asyncpg
import pytest

from leaderboard.domain import Window
from leaderboard.history import RECENT_SQL, PostgresMatchHistory, ScoredMatch
from leaderboard.partitions import PartitionMaintainer
from leaderboard.periods import Period, PeriodResolver
from leaderboard.players import PostgresPlayerDirectory
from leaderboard.ranking import TieBreakEncoder
from leaderboard.wiring import STORAGE_ERRORS
from tests.conftest import NOW, FixedClock, submission

DATABASE_URL = os.environ.get("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(DATABASE_URL is None, reason="TEST_DATABASE_URL is not set")

PERIODS = PeriodResolver(NOW.replace(month=1, day=1, hour=0))
ENCODER = TieBreakEncoder()


@pytest.fixture
async def pool() -> AsyncIterator[asyncpg.Pool]:
    async with asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=4) as opened:
        yield opened


@pytest.fixture
async def history(pool: asyncpg.Pool) -> PostgresMatchHistory:
    # The same pool for writes and reads: replication lag is not what these tests are about.
    store = PostgresMatchHistory(pool, pool)
    await store.ensure_partitions(NOW.date() - timedelta(days=40), NOW.date() + timedelta(days=1))
    return store


@pytest.fixture
def game_id() -> str:
    return f"test-{uuid.uuid4().hex[:12]}"


def scores_for(score: int) -> list[tuple[Period, int]]:
    return [
        (period, ENCODER.encode(score, period, period.elapsed_seconds(NOW)))
        for period in (PERIODS.resolve(window, NOW) for window in Window)
    ]


async def test_record_stores_a_match_once_and_only_raises_the_best(
    history: PostgresMatchHistory, pool: asyncpg.Pool, game_id: str
) -> None:
    first = ScoredMatch(submission(game_id=game_id, match_id="m-1", score=100), scores_for(100))
    await history.record_many([first])
    await history.record_many([first])  # a batch redelivered by Kafka
    second = submission(game_id=game_id, match_id="m-2", score=50)
    await history.record_many([ScoredMatch(second, scores_for(50))])

    events = await pool.fetchval("SELECT count(*) FROM score_events WHERE game_id = $1", game_id)
    best = await pool.fetch(
        "SELECT composite FROM best_scores WHERE game_id = $1 AND user_id = 1", game_id
    )
    assert events == 2
    assert [ENCODER.decode(row["composite"]) for row in best] == [100, 100, 100]


async def test_one_batch_holds_duplicates_and_several_results_of_one_player(
    history: PostgresMatchHistory, pool: asyncpg.Pool, game_id: str
) -> None:
    low = ScoredMatch(submission(game_id=game_id, match_id="m-1", score=100), scores_for(100))
    high = ScoredMatch(submission(game_id=game_id, match_id="m-2", score=300), scores_for(300))

    await history.record_many([low, high, low])

    events = await pool.fetchval("SELECT count(*) FROM score_events WHERE game_id = $1", game_id)
    best = await pool.fetch(
        "SELECT composite FROM best_scores WHERE game_id = $1 AND user_id = 1", game_id
    )
    assert events == 2
    assert [ENCODER.decode(row["composite"]) for row in best] == [300, 300, 300]


async def test_recent_returns_the_newest_matches_after_the_bound(
    history: PostgresMatchHistory, game_id: str
) -> None:
    for days_ago in (0, 1, 2, 35):
        played_at = NOW - timedelta(days=days_ago)
        match = submission(game_id=game_id, match_id=f"m-{days_ago}", played_at=played_at)
        await history.record_many([ScoredMatch(match, [])])

    since, until = NOW - timedelta(days=30), NOW + timedelta(minutes=5)
    matches = await history.recent(game_id, 1, since, until, limit=2)

    assert [(match.match_id, match.played_at) for match in matches] == [
        ("m-0", NOW),
        ("m-1", NOW - timedelta(days=1)),
    ]


async def test_history_query_reads_only_the_partitions_of_the_window(
    history: PostgresMatchHistory, pool: asyncpg.Pool, game_id: str
) -> None:
    since, until = NOW - timedelta(days=3), NOW + timedelta(minutes=5)
    plan = await pool.fetchval(f"EXPLAIN (FORMAT JSON) {RECENT_SQL}", game_id, 1, since, until, 20)

    scanned = {node for node in _relations(json.loads(plan)) if node.startswith("score_events_")}
    expected = {f"score_events_{day:%Y%m%d}" for day in (NOW - timedelta(days=d) for d in range(4))}
    assert scanned == expected


async def test_match_after_the_last_prepared_day_is_stored_once_maintenance_ran(
    history: PostgresMatchHistory, pool: asyncpg.Pool, game_id: str
) -> None:
    # Far beyond every partition the service or the other tests create; dropped at the end.
    later = NOW + timedelta(days=3650)
    days = [later.date() + timedelta(days=offset) for offset in range(-7, 8)]
    await _drop_partitions(pool, days)
    match = submission(game_id=game_id, match_id="m-later", played_at=later)
    try:
        with pytest.raises(asyncpg.PostgresError, match="no partition"):
            await history.record_many([ScoredMatch(match, [])])

        await PartitionMaintainer(history, FixedClock(later), STORAGE_ERRORS).ensure()
        await history.record_many([ScoredMatch(match, [])])

        stored = await pool.fetchval(
            "SELECT count(*) FROM score_events WHERE game_id = $1", game_id
        )
        assert stored == 1
    finally:
        await _drop_partitions(pool, days)


async def test_usernames_of_a_page_come_from_one_query(pool: asyncpg.Pool) -> None:
    first_id = 9_000_000_000 + uuid.uuid4().int % 1_000_000 * 10
    await pool.executemany(
        "INSERT INTO players (user_id, username) VALUES ($1, $2) ON CONFLICT DO NOTHING",
        [(first_id, "alice"), (first_id + 1, "bob")],
    )

    names = await PostgresPlayerDirectory(pool).usernames([first_id, first_id + 1, first_id + 2])

    assert names == {first_id: "alice", first_id + 1: "bob"}


async def _drop_partitions(pool: asyncpg.Pool, days: list[date]) -> None:
    for day in days:
        await pool.execute(f"DROP TABLE IF EXISTS score_events_{day:%Y%m%d}")


def _relations(plan: object) -> list[str]:
    """Names of all relations in an EXPLAIN (FORMAT JSON) plan, at any depth."""
    if isinstance(plan, list):
        return [name for item in plan for name in _relations(item)]
    if isinstance(plan, dict):
        own = [plan["Relation Name"]] if "Relation Name" in plan else []
        return own + [name for value in plan.values() for name in _relations(value)]
    return []
