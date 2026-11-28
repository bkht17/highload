import asyncio
from datetime import date, timedelta

from leaderboard.partitions import PartitionMaintainer
from tests.conftest import NOW, FixedClock

TODAY = NOW.date()


class RecordingStore:
    """Remembers every requested range; the first `failures` calls fail like a database that is
    down. Each call moves the clock a day forward, as if a day passed between two checks."""

    def __init__(self, clock: FixedClock, failures: int = 0) -> None:
        self.clock = clock
        self.failures = failures
        self.ranges: list[tuple[date, date]] = []
        self.called = asyncio.Event()

    async def ensure_partitions(self, first_day: date, last_day: date) -> None:
        self.clock.moment += timedelta(days=1)
        self.called.set()
        if self.failures:
            self.failures -= 1
            raise OSError("connection refused")
        self.ranges.append((first_day, last_day))


async def run_until(maintainer: PartitionMaintainer, store: RecordingStore, ranges: int) -> None:
    task = asyncio.create_task(maintainer.run())
    while len(store.ranges) < ranges:
        store.called.clear()
        await asyncio.wait_for(store.called.wait(), timeout=1)
    task.cancel()


async def test_partitions_cover_accepted_results_and_a_week_ahead() -> None:
    clock = FixedClock(NOW)
    store = RecordingStore(clock)

    await PartitionMaintainer(store, clock, (OSError,)).ensure()

    assert store.ranges == [(TODAY - timedelta(days=7), TODAY + timedelta(days=7))]


async def test_maintenance_moves_the_partitions_forward_with_the_clock() -> None:
    clock = FixedClock(NOW)
    store = RecordingStore(clock)
    maintainer = PartitionMaintainer(store, clock, (OSError,), interval=timedelta(0))

    await run_until(maintainer, store, ranges=2)

    first, second = store.ranges[:2]
    assert second == (first[0] + timedelta(days=1), first[1] + timedelta(days=1))


async def test_maintenance_survives_a_failed_attempt() -> None:
    clock = FixedClock(NOW)
    store = RecordingStore(clock, failures=1)
    maintainer = PartitionMaintainer(store, clock, (OSError,), interval=timedelta(0))

    await run_until(maintainer, store, ranges=1)

    assert len(store.ranges) == 1
