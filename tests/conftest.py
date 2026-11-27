from collections.abc import AsyncIterator, Collection
from dataclasses import replace
from datetime import UTC, datetime

import pytest
from fakeredis import FakeAsyncRedis

from leaderboard.config import Settings
from leaderboard.domain import MatchRecord, ScoreSubmission
from leaderboard.periods import Period
from leaderboard.service import LeaderboardService
from leaderboard.wiring import build_service

NOW = datetime(2026, 10, 30, 12, 0, tzinfo=UTC)
BASE_SUBMISSION = ScoreSubmission(
    game_id="arena", match_id="m-1", user_id=1, score=100, played_at=NOW
)
USERNAMES = {1: "alice", 2: "bob", 10: "judy"}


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

    async def record(self, submission: ScoreSubmission, scores: list[tuple[Period, int]]) -> None:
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

    async def usernames(self, user_ids: Collection[int]) -> dict[int, str]:
        return {user_id: self._names[user_id] for user_id in user_ids if user_id in self._names}


def submission(**changes: object) -> ScoreSubmission:
    return replace(BASE_SUBMISSION, **changes)


@pytest.fixture
async def redis() -> AsyncIterator[FakeAsyncRedis]:
    client = FakeAsyncRedis(decode_responses=True)
    yield client
    await client.aclose()


@pytest.fixture
def history() -> InMemoryMatchHistory:
    return InMemoryMatchHistory()


@pytest.fixture
def service(redis: FakeAsyncRedis, history: InMemoryMatchHistory) -> LeaderboardService:
    return build_service(
        redis, history, InMemoryPlayerDirectory(USERNAMES), Settings(), FixedClock(NOW)
    )
