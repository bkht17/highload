"""Keeps the daily partitions of score_events ahead of the clock while the service runs.

Start-up creates partitions up to PARTITIONS_AHEAD days ahead. A service that then runs for
longer without a restart would reach the last of them, and from that day on every match would be
accepted by Redis and then fail in PostgreSQL (no partition for its row). The maintainer repeats
the start-up step every hour, so the window moves with the clock.
"""

import asyncio
import logging
from datetime import date, timedelta
from typing import Protocol

from leaderboard.history import PARTITIONS_AHEAD
from leaderboard.ports import Clock
from leaderboard.service import MAX_RESULT_AGE

# A week of headroom against a one-hour period: many failed attempts in a row before it matters.
PARTITION_CHECK_INTERVAL = timedelta(hours=1)

logger = logging.getLogger(__name__)


class PartitionStore(Protocol):
    async def ensure_partitions(self, first_day: date, last_day: date) -> None: ...


class PartitionMaintainer:
    def __init__(
        self,
        store: PartitionStore,
        clock: Clock,
        errors: tuple[type[Exception], ...],
        interval: timedelta = PARTITION_CHECK_INTERVAL,
    ) -> None:
        self._store = store
        self._clock = clock
        self._errors = errors
        self._interval = interval

    async def ensure(self) -> None:
        """Every day a result may still be accepted for, up to PARTITIONS_AHEAD days ahead."""
        today = self._clock.now().date()
        await self._store.ensure_partitions(today - MAX_RESULT_AGE, today + PARTITIONS_AHEAD)

    async def run(self) -> None:
        """Repeats ensure() until cancelled. A failed attempt (the database is down) is logged and
        retried at the next period instead of stopping the loop."""
        while True:
            await asyncio.sleep(self._interval.total_seconds())
            try:
                await self.ensure()
            except self._errors:
                logger.exception("could not create the partitions ahead, retrying later")
