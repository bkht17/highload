"""Business logic of the leaderboard. Transport-agnostic: gRPC and REST call the same methods."""

import hashlib
import re
from datetime import UTC, timedelta

from leaderboard.cache import TtlCache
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
from leaderboard.idempotency import IdempotencyGuard, WriteOutcome
from leaderboard.periods import Period, PeriodResolver
from leaderboard.ports import Clock, MatchHistoryReader, PlayerDirectory, ScoreLog
from leaderboard.ranking import TieBreakEncoder
from leaderboard.repository import LeaderboardRepository, StoredScore
from leaderboard.resilience import RateLimiter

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

type TopPageKey = tuple[str, Window, str, int, int]


class LeaderboardService:
    def __init__(
        self,
        repository: LeaderboardRepository,
        guard: IdempotencyGuard,
        log: ScoreLog,
        history: MatchHistoryReader,
        players: PlayerDirectory,
        periods: PeriodResolver,
        encoder: TieBreakEncoder,
        clock: Clock,
        top_cache: TtlCache[TopPageKey, TopPage],
        write_limiter: RateLimiter,
    ) -> None:
        self._repository = repository
        self._guard = guard
        self._log = log
        self._history = history
        self._players = players
        self._periods = periods
        self._encoder = encoder
        self._clock = clock
        self._top_cache = top_cache
        self._write_limiter = write_limiter

    async def submit_score(self, submission: ScoreSubmission) -> SubmitResult:
        """Accepts a match once it is durable in Kafka; the leaderboard and the history are
        updated by the consumers within the SIS #1 freshness budget of 2 s (202 Accepted)."""
        self._validate_submission(submission)
        self._write_limiter.check(submission.game_id)
        outcome = await self._guard.claim(
            idempotency_key=f"{submission.game_id}:{submission.match_id}",
            fingerprint=self._fingerprint(submission),
        )
        if outcome is WriteOutcome.CONFLICT:
            raise IdempotencyConflictError("match_id was already used with a different payload")
        # A replay is published again on purpose: if the first attempt claimed the match_id and
        # then failed to reach Kafka, the retry is the only chance to publish it. The consumers
        # are idempotent, so a match that did reach Kafka twice changes nothing.
        await self._log.publish(submission)
        return SubmitResult(replayed=outcome is WriteOutcome.REPLAYED)

    async def top(self, game_id: str, window: Window, limit: int, offset: int) -> TopPage:
        if not 1 <= limit <= MAX_PAGE_SIZE:
            raise InvalidRequestError(f"limit must be between 1 and {MAX_PAGE_SIZE}")
        if offset < 0 or offset + limit > MAX_PAGE_DEPTH:
            raise InvalidRequestError(f"offset + limit must not exceed {MAX_PAGE_DEPTH}")

        period = self._current_period(window)
        key = (game_id, window, period.label, offset, limit)
        return await self._top_cache.get_or_load(
            key, lambda: self._load_top(game_id, period, offset, limit)
        )

    async def _load_top(self, game_id: str, period: Period, offset: int, limit: int) -> TopPage:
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
