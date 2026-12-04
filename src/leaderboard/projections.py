"""The two stores built from the Kafka log, each by its own consumer group (SIS #1, W4-W7).

Separate groups make them independent: a slow or failed PostgreSQL delays only the history
copy, while the leaderboard in Redis keeps updating, and each group scales on its own.
"""

from collections.abc import Sequence
from typing import Protocol

from leaderboard.domain import ScoreSubmission
from leaderboard.history import ScoredMatch
from leaderboard.repository import BoardUpdate, LeaderboardRepository
from leaderboard.scoring import ScoreCalculator


class MatchHistoryWriter(Protocol):
    async def record_many(self, matches: Sequence[ScoredMatch]) -> None: ...


class RedisProjection:
    """The leaderboards: ZADD GT of every match's composite into each of its three windows."""

    name = "redis"

    def __init__(self, repository: LeaderboardRepository, calculator: ScoreCalculator) -> None:
        self._repository = repository
        self._calculator = calculator

    async def apply(self, submissions: Sequence[ScoreSubmission]) -> None:
        updates = [
            BoardUpdate(submission.game_id, period, submission.user_id, composite)
            for submission in submissions
            for period, composite in self._calculator.board_scores(submission)
        ]
        await self._repository.raise_scores(updates)


class PostgresProjection:
    """The system of record: every match and each best result, in one statement per batch."""

    name = "postgres"

    def __init__(self, history: MatchHistoryWriter, calculator: ScoreCalculator) -> None:
        self._history = history
        self._calculator = calculator

    async def apply(self, submissions: Sequence[ScoreSubmission]) -> None:
        await self._history.record_many(
            [
                ScoredMatch(submission, self._calculator.board_scores(submission))
                for submission in submissions
            ]
        )
