"""PostgreSQL reads of the API behind a circuit breaker and a bulkhead.

The two reads degrade differently, because they matter differently:
- names are decoration on a leaderboard page: without PostgreSQL the page is still served from
  Redis, only without names (graceful degradation), instead of failing the whole GetTop;
- the match history has nothing to fall back to: it fails fast with UNAVAILABLE, which the
  client retries later, instead of waiting out the database timeout.
"""

import logging
from collections.abc import Collection
from datetime import datetime

from leaderboard.domain import DependencyUnavailableError, MatchRecord
from leaderboard.ports import MatchHistoryReader, PlayerDirectory
from leaderboard.resilience import Bulkhead, CircuitBreaker

logger = logging.getLogger(__name__)


class DegradingPlayerDirectory:
    def __init__(
        self,
        directory: PlayerDirectory,
        breaker: CircuitBreaker,
        failures: tuple[type[Exception], ...],
    ) -> None:
        self._directory = directory
        self._breaker = breaker
        self._failures = failures

    async def usernames(self, user_ids: Collection[int]) -> dict[int, str]:
        try:
            return await self._breaker.call(lambda: self._directory.usernames(user_ids))
        except (DependencyUnavailableError, *self._failures) as error:
            logger.warning("serving ranks without names: %s", error)
            return {}


class ProtectedHistoryReader:
    def __init__(
        self, reader: MatchHistoryReader, breaker: CircuitBreaker, bulkhead: Bulkhead
    ) -> None:
        self._reader = reader
        self._breaker = breaker
        self._bulkhead = bulkhead

    async def recent(
        self, game_id: str, user_id: int, since: datetime, until: datetime, limit: int
    ) -> list[MatchRecord]:
        async with self._bulkhead.slot():
            return await self._breaker.call(
                lambda: self._reader.recent(game_id, user_id, since, until, limit)
            )
