"""SIS #3: PostgreSQL before and after each tuning step, on the queries of the service.

Seeds 1M players and 100K matches a day for 61 days, then changes one thing at a time and
measures the same queries before and after the change, saving EXPLAIN ANALYZE of both:

1. index       the history query on a flat table, without and with its composite index;
2. batching    the names of a Top-100 page: 100 queries (N+1) against one `= ANY($1)`;
3. pooling     a new connection per request against a pool, directly and through PgBouncer;
4. partitions  a flat table against daily partitions: a one-day query, the history query,
               writes and retention (DELETE of a day against DROP of its partition);
5. replica     a mixed load with every read on the primary against reads on the replica.

The baseline (flat) table lives in the schema `baseline`; the service's own tables are the tuned
version. Needs the PostgreSQL stack of docker-compose.yml (`make db-up`).
"""

import argparse
import asyncio
import itertools
import json
import random
import statistics
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Protocol

import asyncpg
from run_benchmark import LoadRun, LoadRunner, percentiles_ms

from leaderboard.config import Settings
from leaderboard.domain import Window
from leaderboard.history import RECENT_SQL, RECORD_SQL
from leaderboard.periods import PeriodResolver
from leaderboard.players import USERNAMES_SQL
from leaderboard.ranking import TIE_SLOTS, TieBreakEncoder
from leaderboard.service import HISTORY_WINDOW, MAX_CLOCK_SKEW

type Send = Callable[[int], Awaitable[object]]

GAME_ID = "bench"
HISTORY_SIZE = 20
PAGE_SIZE = 100
MAX_SEED_SCORE = 100_000
FLAT_TABLE = "baseline.score_events"
PARTITIONED_TABLE = "score_events"
WITH_INDEX = "+ index (game_id, user_id, played_at DESC)"

CREATE_FLAT_SQL = f"""
CREATE SCHEMA IF NOT EXISTS baseline;
CREATE TABLE IF NOT EXISTS {FLAT_TABLE} (
    game_id   text        NOT NULL,
    match_id  text        NOT NULL,
    user_id   bigint      NOT NULL,
    score     bigint      NOT NULL,
    played_at timestamptz NOT NULL,
    PRIMARY KEY (game_id, match_id, played_at)
)
"""
DROP_FLAT_INDEX_SQL = "DROP INDEX IF EXISTS baseline.score_events_player_history_idx"
CREATE_FLAT_INDEX_SQL = f"""
CREATE INDEX score_events_player_history_idx ON {FLAT_TABLE} (game_id, user_id, played_at DESC)
"""
SEED_PLAYERS_SQL = """
INSERT INTO players (user_id, username)
SELECT id, 'player_' || id FROM generate_series(1, $1::bigint) AS id
ON CONFLICT DO NOTHING
"""
# One day of matches, spread evenly over the day, for random players with random scores.
SEED_DAY_SQL = """
INSERT INTO score_events (game_id, match_id, user_id, score, played_at)
SELECT $1,
       'seed-' || to_char($2::date, 'YYYYMMDD') || '-' || n,
       1 + floor(random() * $4::bigint)::bigint,
       floor(random() * $5::bigint)::bigint,
       ($2::date)::timestamp AT TIME ZONE 'UTC' + n * (interval '1 day' / $3::int)
FROM generate_series(0, $3::int - 1) AS n
ON CONFLICT DO NOTHING
"""
COPY_DAY_SQL = f"""
INSERT INTO {FLAT_TABLE}
SELECT game_id, match_id, user_id, score, played_at
FROM score_events
WHERE game_id = $1 AND played_at >= $2 AND played_at < $3
ON CONFLICT DO NOTHING
"""
COUNT_DAY_SQL = """
SELECT count(*) FROM score_events WHERE game_id = $1 AND played_at >= $2 AND played_at < $3
"""
SEED_BEST_SQL = f"""
INSERT INTO best_scores (game_id, time_window, period, user_id, composite)
SELECT game_id, 'alltime', 'all', user_id, max(score) * {TIE_SLOTS}
FROM score_events
WHERE game_id = $1
GROUP BY game_id, user_id
ON CONFLICT DO NOTHING
"""

USERNAME_SQL = "SELECT user_id, username FROM players WHERE user_id = $1"
# The history query as first written: without the upper bound, the planner cannot skip the empty
# partitions created ahead, and the merge of the partitions probes every one of them.
OPEN_ENDED_HISTORY_SQL = """
SELECT match_id, score, played_at
FROM score_events
WHERE game_id = $1 AND user_id = $2 AND played_at >= $3
ORDER BY played_at DESC
LIMIT $4
"""
INSERT_SQL = """
INSERT INTO {table} (game_id, match_id, user_id, score, played_at) VALUES ($1, $2, $3, $4, $5)
"""
# A whole day of one game: what rebuilding a daily leaderboard from the raw matches reads.
DAY_REPORT_SQL = """
SELECT user_id, max(score) AS best
FROM {table}
WHERE game_id = $1 AND played_at >= $2 AND played_at < $3
GROUP BY user_id
ORDER BY best DESC
LIMIT 100
"""
DELETE_DAY_SQL = f"""
DELETE FROM {FLAT_TABLE} WHERE game_id = $1 AND played_at >= $2 AND played_at < $3
"""
DROP_DAY_SQL = "SELECT drop_score_partitions_before($1)"

OPEN_CONNECTIONS_SQL = """
SELECT count(*) FROM pg_stat_activity
WHERE backend_type = 'client backend' AND datname = 'leaderboard' AND pid <> pg_backend_pid()
"""
REPLAY_LAG_SQL = """
SELECT coalesce(extract(epoch FROM max(replay_lag)), 0) * 1000 FROM pg_stat_replication
"""
REPLICA_BEHIND_SQL = """
SELECT coalesce(max(pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)), 0) FROM pg_stat_replication
"""
SETTLE_ATTEMPTS = 600  # 60 s of polling every 100 ms
WAL_POSITION_SQL = "SELECT pg_current_wal_lsn()::text"
WAL_SINCE_SQL = "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), $1::text::pg_lsn)"
TOP_STATEMENTS_SQL = """
SELECT calls,
       round(mean_exec_time::numeric, 2) AS mean_ms,
       round(total_exec_time::numeric) AS total_ms,
       left(regexp_replace(query, '\\s+', ' ', 'g'), 110) AS query
FROM pg_stat_statements
WHERE query NOT ILIKE '%pg_stat%' AND query NOT ILIKE 'EXPLAIN%'
ORDER BY total_exec_time DESC
LIMIT 8
"""


@dataclass(frozen=True, slots=True)
class DatabaseConfig:
    primary_url: str
    bouncer_url: str
    replica_url: str
    players: int
    days: int
    matches_per_day: int
    concurrency: int
    requests: int
    slow_requests: int
    storm_concurrency: int
    storm_requests: int
    mixed_requests: int
    write_rate: int
    rate_seconds: int
    repeats: int
    output_dir: Path


@dataclass(frozen=True, slots=True)
class Pools:
    primary: asyncpg.Pool  # direct to the primary
    bouncer: asyncpg.Pool  # the primary through PgBouncer
    bouncer_reads: asyncpg.Pool  # a second client pool to the primary through PgBouncer
    replica: asyncpg.Pool  # the replica through PgBouncer


@dataclass(frozen=True, slots=True)
class Measurement:
    step: str
    scenario: str
    variant: str
    requests: int
    p50_ms: float
    p95_ms: float
    p99_ms: float
    p99_min_ms: float
    p99_max_ms: float
    throughput_rps: float
    failed: int
    # Peak number of connections open on the primary during the runs, idle ones included.
    primary_connections: int

    @classmethod
    def from_runs(
        cls, step: str, scenario: str, variant: str, runs: list[LoadRun], connections: int
    ) -> "Measurement":
        """The median of each figure over the repeats, and the range of p99 between them."""
        stats = [percentiles_ms(run.samples) for run in runs]
        p99s = [p99 for _, _, p99 in stats]
        return cls(
            step=step,
            scenario=scenario,
            variant=variant,
            requests=sum(len(run.samples) + run.failed for run in runs),
            p50_ms=round(statistics.median(p50 for p50, _, _ in stats), 2),
            p95_ms=round(statistics.median(p95 for _, p95, _ in stats), 2),
            p99_ms=round(statistics.median(p99s), 2),
            p99_min_ms=min(p99s),
            p99_max_ms=max(p99s),
            throughput_rps=round(statistics.median(len(r.samples) / r.elapsed for r in runs), 1),
            failed=sum(run.failed for run in runs),
            primary_connections=connections,
        )


@dataclass(frozen=True, slots=True)
class Operation:
    """A one-off statement measured once: how long it took and how much WAL it wrote."""

    step: str
    action: str
    variant: str
    duration_ms: float
    wal_mb: float


@dataclass(frozen=True, slots=True)
class ReplicationLag:
    variant: str
    median_ms: float
    max_ms: float


def on_flat_table(sql: str) -> str:
    """The same statement against the flat baseline table instead of the partitioned one."""
    return sql.replace(f"FROM {PARTITIONED_TABLE}", f"FROM {FLAT_TABLE}")


def day_bounds(day: date) -> tuple[datetime, datetime]:
    start = datetime(day.year, day.month, day.day, tzinfo=UTC)
    return start, start + timedelta(days=1)


class Dataset:
    """Seeds the tables once; a re-run only fills in what is missing."""

    def __init__(self, primary: asyncpg.Pool, config: DatabaseConfig) -> None:
        self._primary = primary
        self._config = config
        first_day = datetime.now(UTC).date() - timedelta(days=config.days - 1)
        self.days = [first_day + timedelta(days=offset) for offset in range(config.days)]

    async def prepare(self) -> None:
        await self._primary.execute(CREATE_FLAT_SQL)
        await self._primary.execute(SEED_PLAYERS_SQL, self._config.players)
        for day in self.days:
            await self.ensure_day(day)
        await self._primary.execute(SEED_BEST_SQL, GAME_ID)
        for table in ("players", PARTITIONED_TABLE, FLAT_TABLE, "best_scores"):
            await self._primary.execute(f"VACUUM (ANALYZE) {table}")

    async def ensure_day(self, day: date) -> None:
        """Seeds one day into the partitioned table and copies the same rows into the flat one."""
        start, end = day_bounds(day)
        await self._primary.execute("SELECT ensure_score_partitions($1, $1)", day)
        seeded = await self._primary.fetchval(COUNT_DAY_SQL, GAME_ID, start, end)
        if seeded >= self._config.matches_per_day:
            return
        print(f"seeding {day}")
        async with self._primary.acquire() as connection, connection.transaction():
            await connection.execute(
                SEED_DAY_SQL,
                GAME_ID,
                day,
                self._config.matches_per_day,
                self._config.players,
                MAX_SEED_SCORE,
            )
            await connection.execute(COPY_DAY_SQL, GAME_ID, start, end)


class Workload:
    """Arguments for the service's queries: random players, new match ids, real composites."""

    def __init__(self, players: int) -> None:
        self._players = players
        self._rng = random.Random(3)
        self._match_ids = (f"w-{uuid.uuid4().hex[:8]}-{n}" for n in itertools.count())
        self._periods = PeriodResolver(Settings().game_epoch)
        self._encoder = TieBreakEncoder()

    def player(self) -> int:
        return self._rng.randint(1, self._players)

    def page(self) -> list[int]:
        return [self.player() for _ in range(PAGE_SIZE)]

    def history_args(self) -> tuple[object, ...]:
        """Arguments of RECENT_SQL, as LeaderboardService.history passes them."""
        now = datetime.now(UTC)
        return GAME_ID, self.player(), now - HISTORY_WINDOW, now + MAX_CLOCK_SKEW, HISTORY_SIZE

    def open_ended_history_args(self) -> tuple[object, ...]:
        return GAME_ID, self.player(), datetime.now(UTC) - HISTORY_WINDOW, HISTORY_SIZE

    def match_args(self) -> tuple[object, ...]:
        score = self._rng.randint(0, MAX_SEED_SCORE)
        return GAME_ID, next(self._match_ids), self.player(), score, datetime.now(UTC)

    def record_args(self) -> tuple[object, ...]:
        """Arguments of RECORD_SQL, the statement the service runs for every accepted match."""
        game_id, match_id, user_id, score, played_at = self.match_args()
        periods = [self._periods.resolve(window, played_at) for window in Window]
        composites = [
            self._encoder.encode(score, period, period.elapsed_seconds(played_at))
            for period in periods
        ]
        windows = [period.window.value for period in periods]
        labels = [period.label for period in periods]
        return game_id, match_id, user_id, score, played_at, windows, labels, composites


class Runner(Protocol):
    async def measure(self, requests: int, send: Send) -> LoadRun: ...


class FixedRateRunner:
    """Open loop: starts a request every 1/rate seconds whether or not earlier ones have finished,
    and times each from its scheduled start. A slow server then shows as growing latency instead
    of a lower request rate (coordinated omission, see SIS #2)."""

    def __init__(self, rate: float) -> None:
        self._rate = rate

    async def measure(self, requests: int, send: Send) -> LoadRun:
        started = time.perf_counter()
        calls = []
        for index in range(requests):
            scheduled = started + index / self._rate
            await asyncio.sleep(max(0.0, scheduled - time.perf_counter()))
            calls.append(asyncio.create_task(self._timed_call(send, index, scheduled)))
        latencies = await asyncio.gather(*calls)
        samples = [latency for latency in latencies if latency is not None]
        return LoadRun(samples, latencies.count(None), time.perf_counter() - started)

    @staticmethod
    async def _timed_call(send: Send, index: int, scheduled: float) -> float | None:
        try:
            await send(index)
        except Exception:
            return None
        return time.perf_counter() - scheduled


class Sampler:
    """Polls one number on a connection of its own while a load runs, keeping every sample."""

    def __init__(self, url: str, sql: str, interval: float = 0.05) -> None:
        self._url = url
        self._sql = sql
        self._interval = interval
        self.samples: list[float] = []

    @asynccontextmanager
    async def running(self) -> AsyncIterator[None]:
        connection = await asyncpg.connect(self._url)
        polling = asyncio.create_task(self._poll(connection))
        try:
            yield
        finally:
            polling.cancel()
            await asyncio.gather(polling, return_exceptions=True)
            await connection.close()

    async def _poll(self, connection: asyncpg.Connection) -> None:
        while True:
            self.samples.append(float(await connection.fetchval(self._sql)))
            await asyncio.sleep(self._interval)


class DatabaseBenchmark:
    def __init__(self, config: DatabaseConfig, pools: Pools) -> None:
        self._config = config
        self._pools = pools
        self._dataset = Dataset(pools.primary, config)
        self._workload = Workload(config.players)
        self._plans_dir = config.output_dir / "sis3-plans"
        self.measurements: list[Measurement] = []
        self.operations: list[Operation] = []
        self.lags: list[ReplicationLag] = []

    async def run(self) -> None:
        await self._dataset.prepare()
        await self._pools.primary.execute("SELECT pg_stat_statements_reset()")
        self._plans_dir.mkdir(parents=True, exist_ok=True)
        steps = (
            self._index_step,
            self._batching_step,
            self._pooling_step,
            self._partitioning_step,
            self._replica_step,
        )
        for step in steps:
            await self._settle()
            await step()

    async def _settle(self) -> None:
        """Lets the background work of the previous step finish before the next one is measured:
        a checkpoint writes out the dirty pages, and the replica replays all of the WAL."""
        await self._pools.primary.execute("CHECKPOINT")
        for _ in range(SETTLE_ATTEMPTS):
            if await self._pools.primary.fetchval(REPLICA_BEHIND_SQL) == 0:
                return
            await asyncio.sleep(0.1)

    async def top_statements(self) -> list[asyncpg.Record]:
        return await self._pools.primary.fetch(TOP_STATEMENTS_SQL)

    async def _index_step(self) -> None:
        step = "1. Index"
        history_sql = on_flat_table(RECENT_SQL)
        history = self._query(self._pools.primary, history_sql, self._workload.history_args)
        insert = self._insert(FLAT_TABLE)

        await self._pools.primary.execute(DROP_FLAT_INDEX_SQL)
        await self._plan("1-history-without-index", history_sql, self._workload.history_args())
        await self._measure(step, "history", "primary key only", history, self._slow_requests)
        await self._measure(step, "insert a match", "primary key only", insert)

        await self._operation(step, "build the index", "6.1M rows", CREATE_FLAT_INDEX_SQL)
        await self._pools.primary.execute(f"ANALYZE {FLAT_TABLE}")
        await self._plan("1-history-with-index", history_sql, self._workload.history_args())
        await self._measure(step, "history", WITH_INDEX, history)
        await self._measure(step, "insert a match", WITH_INDEX, insert)

    async def _batching_step(self) -> None:
        step = "2. N+1"
        page = self._workload.page()
        await self._plan("2-name-of-one-player", USERNAME_SQL, (page[0],))
        await self._plan("2-names-of-a-page", USERNAMES_SQL, (page,))
        scenario = "names of a Top-100 page"
        await self._measure(step, scenario, "100 queries (N+1)", self._names_one_by_one)
        await self._measure(step, scenario, "one query, user_id = ANY($1)", self._names_at_once)

    async def _pooling_step(self) -> None:
        step = "3. Connections"
        direct, bouncer = self._config.primary_url, self._config.bouncer_url
        variants: list[tuple[str, Send]] = [
            ("new connection per request, direct", self._connect_per_request(direct)),
            ("new connection per request, PgBouncer", self._connect_per_request(bouncer)),
            ("pool, direct", self._query(self._pools.primary, RECENT_SQL)),
            ("pool, PgBouncer", self._query(self._pools.bouncer, RECENT_SQL)),
        ]
        for variant, send in variants:
            await self._measure(step, "history", variant, send)

        storm = self._config.storm_concurrency
        scenario = f"{storm} clients connect at once"
        for variant, url in (("direct", direct), ("PgBouncer", bouncer)):
            send = self._connect_per_request(url)
            await self._measure(
                step,
                scenario,
                f"new connection per request, {variant}",
                send,
                requests=self._config.storm_requests,
                concurrency=storm,
            )

    async def _partitioning_step(self) -> None:
        step = "4. Partitioning"
        start, end = day_bounds(self._dataset.days[len(self._dataset.days) // 2])
        day_args = (GAME_ID, start, end)
        for variant, table in (("flat table", FLAT_TABLE), ("daily partitions", PARTITIONED_TABLE)):
            sql = DAY_REPORT_SQL.format(table=table)
            await self._plan(f"4-day-report-{table}", sql, day_args)
            send = self._query(self._pools.primary, sql, lambda: day_args)
            await self._measure(step, "one day's best players", variant, send, self._slow_requests)

        open_ended_args = self._workload.open_ended_history_args
        await self._plan("4-history-lower-bound-only", OPEN_ENDED_HISTORY_SQL, open_ended_args())
        await self._plan("4-history-both-bounds", RECENT_SQL, self._workload.history_args())
        histories = (
            ("flat table + index", on_flat_table(RECENT_SQL), self._workload.history_args),
            ("partitions + index, lower bound only", OPEN_ENDED_HISTORY_SQL, open_ended_args),
            ("partitions + index, both bounds", RECENT_SQL, self._workload.history_args),
        )
        for variant, sql, args in histories:
            history = self._query(self._pools.primary, sql, args)
            await self._measure(step, "history", variant, history)
        for variant, table in (
            ("flat table + index", FLAT_TABLE),
            ("partitions + index", PARTITIONED_TABLE),
        ):
            await self._measure(step, "insert a match", variant, self._insert(table))

        await self._retention(step)

    async def _retention(self, step: str) -> None:
        oldest = self._dataset.days[0]
        start, end = day_bounds(oldest)
        action = "remove the oldest day"
        await self._operation(
            step, action, "flat table: DELETE", DELETE_DAY_SQL, GAME_ID, start, end
        )
        cutoff = oldest + timedelta(days=1)
        await self._operation(step, action, "daily partitions: DROP", DROP_DAY_SQL, cutoff)
        await self._dataset.ensure_day(oldest)  # the next run starts from the same data

    async def _replica_step(self) -> None:
        """The same mixed load twice: closed loop at saturation, then open loop at a fixed rate
        close to what the primary alone can serve. Reads are history and names, half each."""
        step = "5. Read replica"
        readers = (
            ("reads on the primary", self._pools.bouncer_reads),
            ("reads on the replica", self._pools.replica),
        )
        concurrency = self._config.concurrency
        for variant, pool in readers:
            runners = (LoadRunner(concurrency), LoadRunner(concurrency * 2))
            await self._mixed_load(
                step, f"saturation, {variant}", pool, runners, self._config.mixed_requests
            )

        rate = self._config.write_rate
        writes = rate * self._config.rate_seconds
        for variant, pool in readers:
            runners = (FixedRateRunner(rate), FixedRateRunner(rate * 2))
            label = f"{rate} writes/s + {rate * 2} reads/s, {variant}"
            await self._mixed_load(step, label, pool, runners, writes)

    async def _mixed_load(
        self,
        step: str,
        variant: str,
        readers: asyncpg.Pool,
        runners: tuple[Runner, Runner],
        writes: int,
    ) -> None:
        """Writes of new matches and twice as many reads at the same time."""

        def write(_: int) -> Awaitable[object]:
            return self._pools.bouncer.execute(RECORD_SQL, *self._workload.record_args())

        def read(index: int) -> Awaitable[object]:
            if index % 2:
                return readers.fetch(RECENT_SQL, *self._workload.history_args())
            return readers.fetch(USERNAMES_SQL, self._workload.page())

        write_runner, read_runner = runners
        # Warm-up on the pool under test: until this step nothing read from the replica, and a
        # cold cache would be compared with the primary's warm one.
        concurrency = self._config.concurrency
        await asyncio.gather(
            LoadRunner(concurrency).measure(self._config.requests // 10, write),
            LoadRunner(concurrency * 2).measure(self._config.requests, read),
        )
        lag = Sampler(self._config.primary_url, REPLAY_LAG_SQL)
        connections = Sampler(self._config.primary_url, OPEN_CONNECTIONS_SQL)
        write_runs, read_runs = [], []
        async with lag.running(), connections.running():
            for _ in range(self._config.repeats):
                write_run, read_run = await asyncio.gather(
                    write_runner.measure(writes, write),
                    read_runner.measure(writes * 2, read),
                )
                write_runs.append(write_run)
                read_runs.append(read_run)
        peak = int(max(connections.samples))
        writes_measured = Measurement.from_runs(
            step, "writes: record a match", variant, write_runs, peak
        )
        reads_measured = Measurement.from_runs(
            step, "reads: history and names", variant, read_runs, peak
        )
        replication = ReplicationLag(
            variant, round(statistics.median(lag.samples), 2), max(lag.samples)
        )
        self.measurements += [writes_measured, reads_measured]
        self.lags.append(replication)
        print(
            f"{variant:<60} writes p99={writes_measured.p99_ms}ms "
            f"reads p99={reads_measured.p99_ms}ms lag max={replication.max_ms:.0f}ms"
        )

    @property
    def _slow_requests(self) -> int:
        return self._config.slow_requests

    async def _measure(
        self,
        step: str,
        scenario: str,
        variant: str,
        send: Send,
        requests: int | None = None,
        concurrency: int | None = None,
    ) -> None:
        runner = LoadRunner(concurrency or self._config.concurrency)
        requests = requests or self._config.requests
        await runner.measure(max(1, requests // 20), send)  # warm-up: caches, prepared plans
        connections = Sampler(self._config.primary_url, OPEN_CONNECTIONS_SQL)
        async with connections.running():
            runs = [await runner.measure(requests, send) for _ in range(self._config.repeats)]
        measurement = Measurement.from_runs(
            step, scenario, variant, runs, int(max(connections.samples))
        )
        self.measurements.append(measurement)
        print(
            f"{scenario:<30} {variant:<52} "
            f"p50={measurement.p50_ms}ms p99={measurement.p99_ms}ms failed={measurement.failed}"
        )

    async def _operation(
        self, step: str, action: str, variant: str, sql: str, *args: object
    ) -> None:
        async with self._pools.primary.acquire() as connection:
            wal_start = await connection.fetchval(WAL_POSITION_SQL)
            started = time.perf_counter()
            await connection.execute(sql, *args)
            duration_ms = round((time.perf_counter() - started) * 1000, 1)
            wal_bytes = await connection.fetchval(WAL_SINCE_SQL, wal_start)
        self.operations.append(
            Operation(step, action, variant, duration_ms, round(float(wal_bytes) / 2**20, 2))
        )

    def _query(
        self, pool: asyncpg.Pool, sql: str, args: Callable[[], tuple[object, ...]] | None = None
    ) -> Send:
        make_args = args or self._workload.history_args
        return lambda _: pool.fetch(sql, *make_args())

    def _insert(self, table: str) -> Send:
        sql = INSERT_SQL.format(table=table)
        return lambda _: self._pools.primary.execute(sql, *self._workload.match_args())

    def _connect_per_request(self, url: str) -> Send:
        async def send(_: int) -> object:
            connection = await asyncpg.connect(url)
            try:
                return await connection.fetch(RECENT_SQL, *self._workload.history_args())
            finally:
                await connection.close()

        return send

    async def _names_one_by_one(self, _: int) -> dict[int, str]:
        async with self._pools.primary.acquire() as connection:
            rows = [
                await connection.fetchrow(USERNAME_SQL, user_id)
                for user_id in self._workload.page()
            ]
        return {row["user_id"]: row["username"] for row in rows if row is not None}

    async def _names_at_once(self, _: int) -> dict[int, str]:
        rows = await self._pools.primary.fetch(USERNAMES_SQL, self._workload.page())
        return {row["user_id"]: row["username"] for row in rows}

    async def _plan(self, name: str, sql: str, args: tuple[object, ...]) -> None:
        rows = await self._pools.primary.fetch(f"EXPLAIN (ANALYZE, BUFFERS) {sql}", *args)
        plan = "\n".join(row[0] for row in rows)
        (self._plans_dir / f"{name}.txt").write_text(f"{sql.strip()}\n\n{plan}\n")


def parse_config() -> DatabaseConfig:
    parser = argparse.ArgumentParser(description=__doc__)
    credentials = "postgresql://leaderboard:leaderboard"
    parser.add_argument("--primary-url", default=f"{credentials}@localhost:5442/leaderboard")
    parser.add_argument("--bouncer-url", default=f"{credentials}@localhost:6442/leaderboard")
    parser.add_argument(
        "--replica-url", default=f"{credentials}@localhost:6442/leaderboard_replica"
    )
    parser.add_argument("--players", type=int, default=1_000_000)
    parser.add_argument("--days", type=int, default=61)
    parser.add_argument("--matches-per-day", type=int, default=100_000)
    parser.add_argument("--concurrency", type=int, default=16)
    parser.add_argument("--requests", type=int, default=2_000)
    # Seq scans of millions of rows take hundreds of ms; fewer requests keep the run short.
    parser.add_argument("--slow-requests", type=int, default=60)
    parser.add_argument("--storm-concurrency", type=int, default=250)
    parser.add_argument("--storm-requests", type=int, default=500)
    # The mixed load of the replica step: writes per repeat at saturation; for the fixed-rate
    # run, writes per second (reads always run at twice the writes) and its duration.
    parser.add_argument("--mixed-requests", type=int, default=600)
    parser.add_argument("--write-rate", type=int, default=40)
    parser.add_argument("--rate-seconds", type=int, default=20)
    # Every variant runs this many times; the report shows medians and the range of p99.
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--output-dir", type=Path, default=Path("results"))
    return DatabaseConfig(**vars(parser.parse_args()))


def full_pool(url: str, size: int) -> asyncpg.Pool:
    """All connections open before the first measurement, as in the service (see wiring.py)."""
    return asyncpg.create_pool(url, min_size=size, max_size=size)


@asynccontextmanager
async def open_pools(config: DatabaseConfig) -> AsyncIterator[Pools]:
    size = config.concurrency
    async with (
        full_pool(config.primary_url, size) as primary,
        full_pool(config.bouncer_url, size) as bouncer,
        full_pool(config.bouncer_url, size * 2) as bouncer_reads,
        full_pool(config.replica_url, size * 2) as replica,
    ):
        yield Pools(primary, bouncer, bouncer_reads, replica)


def write_report(
    config: DatabaseConfig, benchmark: DatabaseBenchmark, statements: list[asyncpg.Record]
) -> Path:
    data = {
        "date": datetime.now(UTC).isoformat(timespec="seconds"),
        "players": config.players,
        "matches": config.days * config.matches_per_day,
        "days": config.days,
        "concurrency": config.concurrency,
        "requests": config.requests,
        "slow_requests": config.slow_requests,
        "repeats": f"{config.repeats} per variant; medians, p99 range over the repeats",
        "fixed_rate": f"{config.write_rate} writes/s + {config.write_rate * 2} reads/s "
        f"for {config.rate_seconds} s",
    }
    report = {
        **data,
        "measurements": [asdict(item) for item in benchmark.measurements],
        "operations": [asdict(item) for item in benchmark.operations],
        "replication_lag": [asdict(item) for item in benchmark.lags],
    }
    (config.output_dir / "sis3-db.json").write_text(json.dumps(report, indent=2) + "\n")

    lines = ["# SIS #3 benchmark: PostgreSQL before and after each tuning step", ""]
    lines += [f"- **{key}**: {value}" for key, value in data.items()]
    lines += [
        "",
        "## Latency",
        "",
        "| Step | Scenario | Variant | p50, ms | p95, ms | p99, ms | p99 min / max, ms | req/s "
        "| failed | connections on the primary |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    lines += [
        f"| {m.step} | {m.scenario} | {m.variant} | {m.p50_ms} | {m.p95_ms} | {m.p99_ms} "
        f"| {m.p99_min_ms} / {m.p99_max_ms} | {m.throughput_rps} | {m.failed} "
        f"| {m.primary_connections} |"
        for m in benchmark.measurements
    ]
    lines += [
        "",
        "## One-off operations",
        "",
        "| Step | Action | Variant | duration, ms | WAL written, MB |",
        "|---|---|---|---|---|",
    ]
    lines += [
        f"| {o.step} | {o.action} | {o.variant} | {o.duration_ms} | {o.wal_mb} |"
        for o in benchmark.operations
    ]
    lines += [
        "",
        "## Replication lag during the mixed load",
        "",
        "| Variant | median, ms | max, ms |",
        "|---|---|---|",
    ]
    lines += [f"| {lag.variant} | {lag.median_ms} | {lag.max_ms} |" for lag in benchmark.lags]
    lines += [
        "",
        "## Top statements by total time (pg_stat_statements)",
        "",
        "| calls | mean, ms | total, ms | query |",
        "|---|---|---|---|",
    ]
    lines += [
        f"| {row['calls']} | {row['mean_ms']} | {row['total_ms']} | `{row['query']}` |"
        for row in statements
    ]
    path = config.output_dir / "sis3-db.md"
    path.write_text("\n".join(lines) + "\n")
    return path


async def run(config: DatabaseConfig) -> Path:
    async with open_pools(config) as pools:
        benchmark = DatabaseBenchmark(config, pools)
        await benchmark.run()
        statements = await benchmark.top_statements()
    return write_report(config, benchmark, statements)


def main() -> None:
    print(f"report written to {asyncio.run(run(parse_config()))}")


if __name__ == "__main__":
    main()
