"""Domain types shared by the service core and both transports.

Nothing here knows about Redis, gRPC or HTTP, so the same objects are reused everywhere.
"""

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum


class Window(StrEnum):
    """Time window a leaderboard is computed over."""

    DAILY = "daily"
    WEEKLY = "weekly"
    ALL_TIME = "alltime"


@dataclass(frozen=True, slots=True)
class ScoreSubmission:
    """Result of one finished match, sent by a trusted game server."""

    game_id: str
    match_id: str
    user_id: int
    score: int
    played_at: datetime


@dataclass(frozen=True, slots=True)
class SubmitResult:
    """Outcome of a submission: `replayed` is True when the match was already processed."""

    replayed: bool


@dataclass(frozen=True, slots=True)
class RankedEntry:
    """One row of a leaderboard. `rank` starts at 1; `username` is empty for an unknown player."""

    rank: int
    user_id: int
    score: int
    username: str = ""


@dataclass(frozen=True, slots=True)
class MatchRecord:
    """One accepted match in a player's history."""

    match_id: str
    score: int
    played_at: datetime


@dataclass(frozen=True, slots=True)
class TopPage:
    period: str
    entries: list[RankedEntry]


@dataclass(frozen=True, slots=True)
class PlayerStanding:
    period: str
    player: RankedEntry
    neighbors: list[RankedEntry]


class LeaderboardError(Exception):
    """Base class for errors the transports translate into status codes."""


class InvalidRequestError(LeaderboardError):
    """The request breaks a documented limit (bad score, page too deep, ...)."""


class IdempotencyConflictError(LeaderboardError):
    """The same match_id was already used with a different payload."""


class PlayerNotRankedError(LeaderboardError):
    """The player has no score in the requested window and period."""


class RateLimitedError(LeaderboardError):
    """The caller sends faster than its share of capacity; it should slow down and retry."""


class DependencyUnavailableError(LeaderboardError):
    """A dependency is failing or saturated and the request was refused without waiting for it
    (open circuit breaker, full bulkhead). Like a storage error, it is worth retrying later."""


class OverloadedError(LeaderboardError):
    """The process already serves as many requests as it can; this one is shed at once instead of
    queueing behind them. Unlike a rate limit, it is about the server's capacity, not the caller."""
