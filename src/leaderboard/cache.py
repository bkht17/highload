"""In-process read caches (SIS #1, Table 7): the Top-100 page for 1 s, player names for 60 s.

Both are cache-aside: the reader looks in the cache and loads from the store on a miss. They live
in each process, not in Redis: the Top-100 is one hot key read by every player, and a local copy
turns 60K reads/s on one Redis key into one rebuild per second per process.
"""

import asyncio
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Collection, Hashable
from typing import NamedTuple

from prometheus_client import Counter

from leaderboard.ports import PlayerDirectory

CACHE_REQUESTS = Counter(
    "leaderboard_cache_requests_total",
    "Cache lookups by outcome: hit, miss (this request loads), coalesced (waits for a load "
    "another request already started)",
    ["cache", "outcome"],
)


class _Entry[V](NamedTuple):
    value: V
    expires_at: float


class ExpiringStore[K: Hashable, V]:
    """A bounded map whose entries expire: TTL for freshness, LRU eviction for memory."""

    def __init__(self, ttl: float, max_entries: int, clock: Callable[[], float]) -> None:
        self._ttl = ttl
        self._max_entries = max_entries
        self._clock = clock
        self._entries: OrderedDict[K, _Entry[V]] = OrderedDict()

    def get(self, key: K) -> _Entry[V] | None:
        entry = self._entries.get(key)
        if entry is None or entry.expires_at <= self._clock():
            return None
        self._entries.move_to_end(key)
        return entry

    def put(self, key: K, value: V) -> None:
        self._entries[key] = _Entry(value, self._clock() + self._ttl)
        self._entries.move_to_end(key)
        while len(self._entries) > self._max_entries:
            self._entries.popitem(last=False)


class TtlCache[K: Hashable, V]:
    """Cache-aside with single-flight loading.

    When an entry expires, the many requests that want it at that moment would all rebuild it
    (a cache stampede). Here the first one starts the load and the others await the same task,
    so the store sees one query per key and TTL in this process. The load is shielded: a waiter
    that times out does not cancel it for the others. Failed loads are not cached. A TTL of zero
    turns the cache off completely, single-flight included (the "before" of the benchmark).
    """

    def __init__(
        self,
        name: str,
        ttl: float,
        max_entries: int,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._name = name
        self._enabled = ttl > 0
        self._store: ExpiringStore[K, V] = ExpiringStore(ttl, max_entries, clock)
        self._loading: dict[K, asyncio.Future[V]] = {}

    async def get_or_load(self, key: K, load: Callable[[], Awaitable[V]]) -> V:
        if not self._enabled:
            return await load()
        entry = self._store.get(key)
        if entry is not None:
            CACHE_REQUESTS.labels(self._name, "hit").inc()
            return entry.value
        pending = self._loading.get(key)
        if pending is None:
            CACHE_REQUESTS.labels(self._name, "miss").inc()
            pending = self._start_load(key, load)
        else:
            CACHE_REQUESTS.labels(self._name, "coalesced").inc()
        return await asyncio.shield(pending)

    def _start_load(self, key: K, load: Callable[[], Awaitable[V]]) -> asyncio.Future[V]:
        task = asyncio.ensure_future(load())
        self._loading[key] = task

        def finish(done: asyncio.Future[V]) -> None:
            del self._loading[key]
            if not done.cancelled() and done.exception() is None:
                self._store.put(key, done.result())

        task.add_done_callback(finish)
        return task


class CachedPlayerDirectory:
    """Names change rarely (a rename is the only write, outside this service), and every page of
    every leaderboard needs a hundred of them. Names are cached per player for `ttl` seconds;
    one query loads all the misses of a page at once. An unknown player is cached too, as "",
    so a page full of new players does not query the database on every request."""

    def __init__(
        self,
        directory: PlayerDirectory,
        ttl: float,
        max_entries: int,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._directory = directory
        self._store: ExpiringStore[int, str] = ExpiringStore(ttl, max_entries, clock)

    async def usernames(self, user_ids: Collection[int]) -> dict[int, str]:
        names: dict[int, str] = {}
        missing: list[int] = []
        for user_id in set(user_ids):
            entry = self._store.get(user_id)
            if entry is None:
                missing.append(user_id)
            else:
                names[user_id] = entry.value
        CACHE_REQUESTS.labels("names", "hit").inc(len(names))
        if missing:
            CACHE_REQUESTS.labels("names", "miss").inc(len(missing))
            loaded = await self._directory.usernames(missing)
            for user_id in missing:
                names[user_id] = loaded.get(user_id, "")
                self._store.put(user_id, names[user_id])
        return {user_id: name for user_id, name in names.items() if name}
