import asyncio

import pytest

from leaderboard.cache import CachedPlayerDirectory, TtlCache
from tests.conftest import InMemoryPlayerDirectory


class ManualClock:
    def __init__(self) -> None:
        self.time = 0.0

    def __call__(self) -> float:
        return self.time


class CountingLoader:
    def __init__(self, gate: asyncio.Event | None = None) -> None:
        self.calls = 0
        self._gate = gate

    async def __call__(self) -> str:
        self.calls += 1
        if self._gate is not None:
            await self._gate.wait()
        return f"value-{self.calls}"


async def test_entry_is_served_from_the_cache_until_it_expires() -> None:
    clock = ManualClock()
    cache: TtlCache[str, str] = TtlCache("test", ttl=1.0, max_entries=10, clock=clock)
    load = CountingLoader()

    assert await cache.get_or_load("top", load) == "value-1"
    clock.time = 0.9
    assert await cache.get_or_load("top", load) == "value-1"
    clock.time = 1.0
    assert await cache.get_or_load("top", load) == "value-2"


async def test_concurrent_misses_share_one_load() -> None:
    gate = asyncio.Event()
    load = CountingLoader(gate)
    cache: TtlCache[str, str] = TtlCache("test", ttl=1.0, max_entries=10)

    readers = [asyncio.create_task(cache.get_or_load("top", load)) for _ in range(50)]
    await asyncio.sleep(0)
    gate.set()

    assert set(await asyncio.gather(*readers)) == {"value-1"}
    assert load.calls == 1


async def test_a_failed_load_is_not_cached() -> None:
    cache: TtlCache[str, str] = TtlCache("test", ttl=10.0, max_entries=10)

    async def failing() -> str:
        raise ConnectionError("redis down")

    with pytest.raises(ConnectionError):
        await cache.get_or_load("top", failing)
    assert await cache.get_or_load("top", CountingLoader()) == "value-1"


async def test_a_waiter_that_gives_up_does_not_cancel_the_load_for_others() -> None:
    gate = asyncio.Event()
    load = CountingLoader(gate)
    cache: TtlCache[str, str] = TtlCache("test", ttl=1.0, max_entries=10)

    impatient = asyncio.create_task(cache.get_or_load("top", load))
    patient = asyncio.create_task(cache.get_or_load("top", load))
    await asyncio.sleep(0)
    impatient.cancel()
    gate.set()

    assert await patient == "value-1"
    assert load.calls == 1


async def test_least_recently_used_entry_is_evicted_first() -> None:
    cache: TtlCache[str, str] = TtlCache("test", ttl=10.0, max_entries=2)
    load = CountingLoader()
    await cache.get_or_load("a", load)
    await cache.get_or_load("b", load)
    await cache.get_or_load("a", load)  # "a" is now the most recently used
    await cache.get_or_load("c", load)  # evicts "b"

    assert await cache.get_or_load("a", load) == "value-1"
    assert await cache.get_or_load("b", load) == "value-4"


async def test_names_of_a_page_are_loaded_once_including_unknown_players() -> None:
    directory = InMemoryPlayerDirectory({1: "alice", 2: "bob"})
    cached = CachedPlayerDirectory(directory, ttl=60.0, max_entries=100)

    first = await cached.usernames([1, 2, 3])
    second = await cached.usernames([1, 2, 3])

    assert first == second == {1: "alice", 2: "bob"}
    assert directory.queries == 1


async def test_only_missing_names_are_queried() -> None:
    directory = InMemoryPlayerDirectory({1: "alice", 2: "bob"})
    cached = CachedPlayerDirectory(directory, ttl=60.0, max_entries=100)
    await cached.usernames([1])

    assert await cached.usernames([1, 2]) == {1: "alice", 2: "bob"}
    assert directory.queries == 2


async def test_a_zero_ttl_turns_the_cache_off_including_single_flight() -> None:
    gate = asyncio.Event()
    load = CountingLoader(gate)
    cache: TtlCache[str, str] = TtlCache("test", ttl=0.0, max_entries=10)

    readers = [asyncio.create_task(cache.get_or_load("top", load)) for _ in range(3)]
    await asyncio.sleep(0)
    gate.set()
    await asyncio.gather(*readers)

    assert load.calls == 3
