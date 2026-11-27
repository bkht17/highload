"""Business logic of the leaderboard. Transport-agnostic: gRPC and REST call the same methods."""

import hashlib
import re
from collections.abc import Collection
from datetime import UTC, datetime, timedelta
from typing import Protocol

from leaderboard.domain import (
    IdempotencyConflictError,
    InvalidRequestError,
    MatchRecord,
    PlayerNotRankedError,
    PlayerStanding,
    RankedEntry,
    ScoreSubmission,
    SubmitResult,
    TopPage,
    Window,
)
from leaderboard.idempotency import IdempotentScoreWriter, WriteOutcome
from leaderboard.periods import Period, PeriodResolver
from leaderboard.ranking import TieBreakEncoder
from leaderboard.repository import LeaderboardRepository, StoredScore

DEFAULT_PAGE_SIZE = 100
MAX_PAGE_SIZE = 100
MAX_PAGE_DEPTH = 1000
DEFAULT_NEIGHBORS = 5
MAX_NEIGHBORS = 50
DEFAULT_HISTORY_SIZE = 20
MAX_HISTORY_SIZE = 50
MAX_CLOCK_SKEW = timedelta(minutes=5)
# Game servers deliver a result within seconds; a week covers any outage of theirs. Older results
# are refused, so a write never needs a daily partition that retention may already have dropped.
MAX_RESULT_AGE = timedelta(days=7)
# A player's history shows the last 30 days: the bound lets PostgreSQL skip older partitions.
HISTORY_WINDOW = timedelta(days=30)
IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


class Clock(Protocol):
    def now(self) -> datetime: ...


class MatchHistory(Protocol):
    """Durable record of every accepted match and each best result (PostgreSQL)."""

    async def record(
        self, submission: ScoreSubmission, scores: list[tuple[Period, int]]
    ) -> None: ...

    async def recent(
        self, game_id: str, user_id: int, since: datetime, until: datetime, limit: int
    ) -> list[MatchRecord]: ...


class PlayerDirectory(Protocol):
    async def usernames(self, user_ids: Collection[int]) -> dict[int, str]: ...


class SystemClock:
    def now(self) -> datetime:
        return datetime.now(UTC)


class LeaderboardService:
    def __init__(
        self,
        repository: LeaderboardRepository,
        writer: IdempotentScoreWriter,
        history: MatchHistory,
        players: PlayerDirectory,
        periods: PeriodResolver,
        encoder: TieBreakEncoder,
        clock: Clock,
    ) -> None:
        self._repository = repository
        self._writer = writer
        self._history = history
        self._players = players
        self._periods = periods
        self._encoder = encoder
        self._clock = clock

    async def submit_score(self, submission: ScoreSubmission) -> SubmitResult:
        self._validate_submission(submission)
        scores = [self._composite_for(window, submission) for window in Window]
        outcome = await self._writer.write_once(
            idempotency_key=f"{submission.game_id}:{submission.match_id}",
            fingerprint=self._fingerprint(submission),
            game_id=submission.game_id,
            user_id=submission.user_id,
            scores=scores,
        )
        if outcome is WriteOutcome.CONFLICT:
            raise IdempotencyConflictError("match_id was already used with a different payload")
        # Redis has accepted the match as new or as a repeat of the same payload; both are written
        # to PostgreSQL, where the write is idempotent too. A retry after a failure between the two
        # stores therefore completes the PostgreSQL copy instead of skipping it.
        await self._history.record(submission, scores)
        return SubmitResult(replayed=outcome is WriteOutcome.REPLAYED)

    async def top(self, game_id: str, window: Window, limit: int, offset: int) -> TopPage:
        if not 1 <= limit <= MAX_PAGE_SIZE:
            raise InvalidRequestError(f"limit must be between 1 and {MAX_PAGE_SIZE}")
        if offset < 0 or offset + limit > MAX_PAGE_DEPTH:
            raise InvalidRequestError(f"offset + limit must not exceed {MAX_PAGE_DEPTH}")

        period = self._current_period(window)
        rows = await self._repository.page(game_id, period, offset, limit)
        names = await self._players.usernames([row.user_id for row in rows])
        return TopPage(period.label, self._to_entries(rows, offset, names))

    async def standing(
        self, game_id: str, window: Window, user_id: int, around: int
    ) -> PlayerStanding:
        if not 0 <= around <= MAX_NEIGHBORS:
            raise InvalidRequestError(f"around must be between 0 and {MAX_NEIGHBORS}")

        period = self._current_period(window)
        position = await self._repository.position(game_id, period, user_id)
        if position is None:
            raise PlayerNotRankedError(f"user {user_id} has no score in {period.label}")

        first_index = max(0, position.index - around)
        rows = await self._repository.page(
            game_id, period, first_index, position.index + around - first_index + 1
        )
        names = await self._players.usernames({user_id, *(row.user_id for row in rows)})
        player = RankedEntry(
            position.index + 1,
            user_id,
            self._encoder.decode(position.composite),
            names.get(user_id, ""),
        )
        neighbors = [
            entry
            for entry in self._to_entries(rows, first_index, names)
            if entry.user_id != user_id
        ]
        return PlayerStanding(period.label, player, neighbors)

    async def history(self, game_id: str, user_id: int, limit: int) -> list[MatchRecord]:
        if not 1 <= limit <= MAX_HISTORY_SIZE:
            raise InvalidRequestError(f"limit must be between 1 and {MAX_HISTORY_SIZE}")
        now = self._clock.now()
        # No accepted match is later than now + MAX_CLOCK_SKEW (see _validate_submission).
        until = now + MAX_CLOCK_SKEW
        return await self._history.recent(game_id, user_id, now - HISTORY_WINDOW, until, limit)

    def _current_period(self, window: Window) -> Period:
        return self._periods.resolve(window, self._clock.now())

    def _composite_for(self, window: Window, submission: ScoreSubmission) -> tuple[Period, int]:
        period = self._periods.resolve(window, submission.played_at)
        elapsed = period.elapsed_seconds(submission.played_at)
        return period, self._encoder.encode(submission.score, period, elapsed)

    def _to_entries(
        self, rows: list[StoredScore], first_index: int, names: dict[int, str]
    ) -> list[RankedEntry]:
        return [
            RankedEntry(
                first_index + offset + 1,
                row.user_id,
                self._encoder.decode(row.composite),
                names.get(row.user_id, ""),
            )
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
        now = self._clock.now()
        if submission.played_at > now + MAX_CLOCK_SKEW:
            raise InvalidRequestError("played_at is in the future")
        if submission.played_at < now - MAX_RESULT_AGE:
            raise InvalidRequestError("played_at is more than 7 days old")

    @staticmethod
    def _fingerprint(submission: ScoreSubmission) -> str:
        played_at = submission.played_at.astimezone(UTC).isoformat()
        payload = f"{submission.user_id}|{submission.score}|{played_at}"
        return hashlib.sha256(payload.encode()).hexdigest()
