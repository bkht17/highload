from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime

import pytest
from fakeredis import FakeAsyncRedis

from leaderboard.config import Settings
from leaderboard.domain import ScoreSubmission
from leaderboard.service import LeaderboardService
from leaderboard.wiring import build_service

NOW = datetime(2026, 10, 30, 12, 0, tzinfo=UTC)
BASE_SUBMISSION = ScoreSubmission(
    game_id="arena", match_id="m-1", user_id=1, score=100, played_at=NOW
)


class FixedClock:
    def __init__(self, moment: datetime) -> None:
        self.moment = moment

    def now(self) -> datetime:
        return self.moment


def submission(**changes: object) -> ScoreSubmission:
    return replace(BASE_SUBMISSION, **changes)


@pytest.fixture
async def redis() -> AsyncIterator[FakeAsyncRedis]:
    client = FakeAsyncRedis(decode_responses=True)
    yield client
    await client.aclose()


@pytest.fixture
def service(redis: FakeAsyncRedis) -> LeaderboardService:
    return build_service(redis, Settings(), FixedClock(NOW))
