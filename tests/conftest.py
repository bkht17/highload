from collections.abc import AsyncIterator, Collection, Sequence
from dataclasses import replace
from datetime import UTC, datetime

import pytest
from fakeredis import FakeAsyncRedis

from leaderboard.config import Settings
from leaderboard.domain import MatchRecord, ScoreSubmission
from leaderboard.history import ScoredMatch
from leaderboard.periods import PeriodResolver
from leaderboard.projections import PostgresProjection, RedisProjection
from leaderboard.ranking import TieBreakEncoder
from leaderboard.repository import LeaderboardRepository
from leaderboard.scoring import ScoreCalculator
from leaderboard.service import LeaderboardService
from leaderboard.wiring import build_service

NOW = datetime(2026, 10, 30, 12, 0, tzinfo=UTC)
BASE_SUBMISSION = ScoreSubmission(
    game_id="arena", match_id="m-1", user_id=1, score=100, played_at=NOW
)
USERNAMES = {1: "alice", 2: "bob", 10: "judy"}
# The caches would hide a write from the read right after it; they are tested on their own.
TEST_SETTINGS = Settings(top_cache_ttl=0.0, names_cache_ttl=0.0)


class FixedClock:
    def __init__(self, moment: datetime) -> None:
        self.moment = moment

    def now(self) -> datetime:
        return self.moment


class InMemoryMatchHistory:
    """Stands in for PostgresMatchHistory with the same semantics as its SQL: a match is stored
    once per (game, match, played_at), and a best result is only ever raised."""

    def __init__(self) -> None:
        self.events: dict[tuple[str, str, datetime], ScoreSubmission] = {}
        self.best: dict[tuple[str, str, str, int], int] = {}

    async def record_many(self, matches: Sequence[ScoredMatch]) -> None:
        for submission, scores in matches:
            key = (submission.game_id, submission.match_id, submission.played_at)
            self.events.setdefault(key, submission)
            for period, composite in scores:
                board = (submission.game_id, period.window.value, period.label, submission.user_id)
                self.best[board] = max(self.best.get(board, composite), composite)

    async def recent(
        self, game_id: str, user_id: int, since: datetime, until: datetime, limit: int
    ) -> list[MatchRecord]:
        matches = [
            MatchRecord(event.match_id, event.score, event.played_at)
            for event in self.events.values()
            if event.game_id == game_id
            and event.user_id == user_id
            and since <= event.played_at < until
        ]
        return sorted(matches, key=lambda match: match.played_at, reverse=True)[:limit]


class InMemoryPlayerDirectory:
    def __init__(self, names: dict[int, str]) -> None:
        self._names = names
        self.queries = 0

    async def usernames(self, user_ids: Collection[int]) -> dict[int, str]:
        self.queries += 1
        return {user_id: self._names[user_id] for user_id in user_ids if user_id in self._names}


class InMemoryScoreLog:
    """Stands in for Kafka plus both consumers: every published match is applied to the Redis
    and PostgreSQL projections at once, as if consumer lag were zero. With `deliver=False` the
    matches only queue up, as when the consumers are behind or stopped."""

    def __init__(self, projections: Sequence[RedisProjection | PostgresProjection]) -> None:
        self._projections = projections
        self.published: list[ScoreSubmission] = []
        self.deliver = True

    async def publish(self, submission: ScoreSubmission) -> None:
        self.published.append(submission)
        if self.deliver:
            await self.drain()

    async def drain(self) -> None:
        pending, self.published = self.published, []
        for projection in self._projections:
            await projection.apply(pending)


def submission(**changes: object) -> ScoreSubmission:
    return replace(BASE_SUBMISSION, **changes)


def calculator(settings: Settings = TEST_SETTINGS) -> ScoreCalculator:
    return ScoreCalculator(PeriodResolver(settings.game_epoch), TieBreakEncoder())


@pytest.fixture
async def redis() -> AsyncIterator[FakeAsyncRedis]:
    client = FakeAsyncRedis(decode_responses=True)
    yield client
    await client.aclose()


@pytest.fixture
def history() -> InMemoryMatchHistory:
    return InMemoryMatchHistory()


@pytest.fixture
def score_log(redis: FakeAsyncRedis, history: InMemoryMatchHistory) -> InMemoryScoreLog:
    return InMemoryScoreLog(
        [
            RedisProjection(LeaderboardRepository(redis), calculator()),
            PostgresProjection(history, calculator()),
        ]
    )


@pytest.fixture
def service(
    redis: FakeAsyncRedis, history: InMemoryMatchHistory, score_log: InMemoryScoreLog
) -> LeaderboardService:
    return build_service(
        redis,
        score_log,
        history,
        InMemoryPlayerDirectory(USERNAMES),
        TEST_SETTINGS,
        FixedClock(NOW),
    )
