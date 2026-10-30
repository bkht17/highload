"""Business logic of the leaderboard. Transport-agnostic: gRPC and REST call the same methods."""

import hashlib
import re
from datetime import UTC, datetime, timedelta
from typing import Protocol

from leaderboard.domain import (
    IdempotencyConflictError,
    InvalidRequestError,
    PlayerNotRankedError,
    PlayerStanding,
    RankedEntry,
    ScoreSubmission,
    SubmitResult,
    TopPage,
    Window,
)
from leaderboard.idempotency import IdempotencyStore
from leaderboard.periods import Period, PeriodResolver
from leaderboard.ranking import TieBreakEncoder
from leaderboard.repository import LeaderboardRepository, StoredScore

MAX_PAGE_SIZE = 100
MAX_PAGE_DEPTH = 1000
MAX_NEIGHBORS = 50
MAX_CLOCK_SKEW = timedelta(minutes=5)
IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


class Clock(Protocol):
    def now(self) -> datetime: ...


class SystemClock:
    def now(self) -> datetime:
        return datetime.now(UTC)


class LeaderboardService:
    def __init__(
        self,
        repository: LeaderboardRepository,
        idempotency: IdempotencyStore,
        periods: PeriodResolver,
        encoder: TieBreakEncoder,
        clock: Clock,
    ) -> None:
        self._repository = repository
        self._idempotency = idempotency
        self._periods = periods
        self._encoder = encoder
        self._clock = clock

    async def submit_score(self, submission: ScoreSubmission) -> SubmitResult:
        self._validate_submission(submission)
        idempotency_key = f"{submission.game_id}:{submission.match_id}"
        fingerprint = self._fingerprint(submission)

        known_fingerprint = await self._idempotency.find(idempotency_key)
        if known_fingerprint is not None:
            return self._replay(known_fingerprint, fingerprint)

        scores = [self._composite_for(window, submission) for window in Window]
        await self._repository.save_best(submission.game_id, submission.user_id, scores)

        # Two identical requests may both reach this line; ZADD GT made the second write
        # harmless, so the one that loses SET NX simply reports a replay.
        stored = await self._idempotency.remember(idempotency_key, fingerprint)
        return SubmitResult(replayed=not stored)

    async def top(self, game_id: str, window: Window, limit: int, offset: int) -> TopPage:
        if not 1 <= limit <= MAX_PAGE_SIZE:
            raise InvalidRequestError(f"limit must be between 1 and {MAX_PAGE_SIZE}")
        if offset < 0 or offset + limit > MAX_PAGE_DEPTH:
            raise InvalidRequestError(f"offset + limit must not exceed {MAX_PAGE_DEPTH}")

        period = self._current_period(window)
        rows = await self._repository.page(game_id, period, offset, limit)
        return TopPage(period.label, self._to_entries(rows, first_index=offset))

    async def standing(
        self, game_id: str, window: Window, user_id: int, around: int
    ) -> PlayerStanding:
        if not 0 <= around <= MAX_NEIGHBORS:
            raise InvalidRequestError(f"around must be between 0 and {MAX_NEIGHBORS}")

        period = self._current_period(window)
        position = await self._repository.position(game_id, period, user_id)
        if position is None:
            raise PlayerNotRankedError(f"user {user_id} has no score in {period.label}")

        player = RankedEntry(position.index + 1, user_id, self._encoder.decode(position.composite))
        first_index = max(0, position.index - around)
        rows = await self._repository.page(
            game_id, period, first_index, position.index + around - first_index + 1
        )
        neighbors = [
            entry for entry in self._to_entries(rows, first_index) if entry.user_id != user_id
        ]
        return PlayerStanding(period.label, player, neighbors)

    def _current_period(self, window: Window) -> Period:
        return self._periods.resolve(window, self._clock.now())

    def _composite_for(self, window: Window, submission: ScoreSubmission) -> tuple[Period, int]:
        period = self._periods.resolve(window, submission.played_at)
        elapsed = period.elapsed_seconds(submission.played_at)
        return period, self._encoder.encode(submission.score, period, elapsed)

    def _to_entries(self, rows: list[StoredScore], first_index: int) -> list[RankedEntry]:
        return [
            RankedEntry(first_index + offset + 1, row.user_id, self._encoder.decode(row.composite))
            for offset, row in enumerate(rows)
        ]

    def _validate_submission(self, submission: ScoreSubmission) -> None:
        if not IDENTIFIER_PATTERN.match(submission.game_id):
            raise InvalidRequestError("game_id must be 1-64 letters, digits, '-' or '_'")
        if not IDENTIFIER_PATTERN.match(submission.match_id):
            raise InvalidRequestError("match_id must be 1-64 letters, digits, '-' or '_'")
        if submission.user_id <= 0:
            raise InvalidRequestError("user_id must be positive")
        if submission.played_at.tzinfo is None:
            raise InvalidRequestError("played_at must include a timezone")
        if submission.played_at > self._clock.now() + MAX_CLOCK_SKEW:
            raise InvalidRequestError("played_at is in the future")

    @staticmethod
    def _replay(known_fingerprint: str, fingerprint: str) -> SubmitResult:
        if known_fingerprint != fingerprint:
            raise IdempotencyConflictError("match_id was already used with a different payload")
        return SubmitResult(replayed=True)

    @staticmethod
    def _fingerprint(submission: ScoreSubmission) -> str:
        played_at = submission.played_at.astimezone(UTC).isoformat()
        payload = f"{submission.user_id}|{submission.score}|{played_at}"
        return hashlib.sha256(payload.encode()).hexdigest()
