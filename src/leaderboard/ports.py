"""The interfaces the service core depends on, kept apart from their implementations.

The core never imports Redis, Kafka or asyncpg directly: tests substitute in-memory versions
of these protocols, and the decorators (caches, circuit breakers) wrap one implementation in
another without the core noticing.
"""

from collections.abc import Collection, Sequence
from datetime import UTC, datetime
from typing import Protocol

from leaderboard.domain import MatchRecord, ScoreSubmission


class Clock(Protocol):
    def now(self) -> datetime: ...


class SystemClock:
    def now(self) -> datetime:
        return datetime.now(UTC)


class ScoreLog(Protocol):
    """The durable log of accepted matches (Kafka). Returns once the match is stored."""

    async def publish(self, submission: ScoreSubmission) -> None: ...


class MatchHistoryReader(Protocol):
    async def recent(
        self, game_id: str, user_id: int, since: datetime, until: datetime, limit: int
    ) -> list[MatchRecord]: ...


class PlayerDirectory(Protocol):
    async def usernames(self, user_ids: Collection[int]) -> dict[int, str]: ...


class Projection(Protocol):
    """A store built from the log: applies a batch of matches, idempotently, in any order of
    redelivery (Kafka is at-least-once)."""

    name: str

    async def apply(self, submissions: Sequence[ScoreSubmission]) -> None: ...
