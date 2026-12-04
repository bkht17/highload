"""SIS #4: caching, the Kafka write path and the resilience patterns, each before and after.

1. write path  SubmitScore as in SIS #3 (Redis and PostgreSQL written inside the request) against
               SIS #4 (match_id claim in Redis + Kafka with acks=all; consumers do the rest);
2. batching    the PostgreSQL writer: one statement per match against one per batch;
3. caching     GetTop without and with the Top-100 cache (1 s) and the names cache (60 s);
4. breaker     GetTop and the match history while PostgreSQL hangs, without and with the
               circuit breaker;
5. backlog     the PostgreSQL writer stopped while matches keep coming, then started again:
               the backlog waits in Kafka and the consumer catches up.

Works against the stack of docker-compose.yml (`make up`) and drives it with `docker` (pause
PgBouncer, stop the writer); every step restores what it changed.
"""

import argparse
import asyncio
import json
import statistics
import subprocess
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime
from pathlib import Path

import asyncpg
from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient
from prometheus_client import REGISTRY
from redis.asyncio import Redis
from run_benchmark import LoadRun, LoadRunner
from run_db_benchmark import ClosedLoopRunner

from leaderboard.config import Settings
from leaderboard.domain import DependencyUnavailableError, ScoreSubmission, Window
from leaderboard.history import RECORD_SQL, PostgresMatchHistory
from leaderboard.idempotency import IdempotencyGuard
from leaderboard.periods import PeriodResolver
from leaderboard.players import PostgresPlayerDirectory
from leaderboard.projections import PostgresProjection, RedisProjection
from leaderboard.ranking import TieBreakEncoder
from leaderboard.repository import LeaderboardRepository
from leaderboard.scorelog import KafkaScoreLog, create_producer
from leaderboard.scoring import ScoreCalculator
from leaderboard.service import LeaderboardService
from leaderboard.wiring import (
    BATCH_TIMEOUT_SECONDS,
    REPLICA_STATEMENTS,
    STORAGE_ERRORS,
    build_service,
    connect_postgres,
    connect_redis,
)

WAL_POSITION_SQL = "SELECT pg_current_wal_lsn()::text"
WAL_SINCE_SQL = "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), $1::text::pg_lsn)"
LEADERBOARD_PLAYERS = 10_000
PAGE = 100
WRITER_SERVICE = "pg-writer"
PGBOUNCER_SERVICE = "pgbouncer"


@dataclass(frozen=True, slots=True)
class BenchConfig:
    redis_url: str
    primary_url: str
    bouncer_url: str
    replica_url: str
    kafka: str
    topic: str
    concurrency: int
    readers: int
    requests: int
    matches: int
    batch_size: int
    seconds: int
    repeats: int
    output_dir: Path


@dataclass(frozen=True, slots=True)
class Result:
    step: str
    variant: str
    p50_ms: float
    p95_ms: float
    p99_ms: float
    p99_min_ms: float
    p99_max_ms: float
    rate: float  # requests or events per second
    failed: int
    note: str = ""

    @classmethod
    def from_runs(
        cls, step: str, variant: str, runs: Sequence[LoadRun], note: str = "", per_sample: int = 1
    ) -> "Result":
        """`per_sample`: units handled by one timed call (matches in a batch), so the rate is
        reported in matches per second for every variant."""
        stats = [precise_percentiles_ms(run.samples) for run in runs]
        p99s = [p99 for _, _, p99 in stats]
        return cls(
            step,
            variant,
            round(statistics.median(p50 for p50, _, _ in stats), 2),
            round(statistics.median(p95 for _, p95, _ in stats), 2),
            round(statistics.median(p99s), 2),
            min(p99s),
            max(p99s),
            round(
                statistics.median(len(run.samples) * per_sample / run.elapsed for run in runs), 1
            ),
            sum(run.failed for run in runs),
            note,
        )


def precise_percentiles_ms(samples: list[float]) -> tuple[float, float, float]:
    """p50, p95, p99 in ms to the microsecond: a cache hit takes a few microseconds, which the
    two decimals of the other benchmarks would round to zero."""
    cut_points = statistics.quantiles(samples, n=100, method="inclusive")
    p50, p95, p99 = cut_points[49], cut_points[94], cut_points[98]
    return round(p50 * 1000, 3), round(p95 * 1000, 3), round(p99 * 1000, 3)


class MatchFactory:
    """New, valid matches of one game: unique match ids, players spread over the board."""

    def __init__(self, game_id: str, players: int = LEADERBOARD_PLAYERS) -> None:
        self.game_id = game_id
        self._players = players
        self._tag = uuid.uuid4().hex[:8]
        self._count = 0

    def next(self) -> ScoreSubmission:
        self._count += 1
        return ScoreSubmission(
            game_id=self.game_id,
            match_id=f"{self._tag}-{self._count}",
            user_id=1 + self._count % self._players,
            score=(self._count * 7919) % 100_000,
            played_at=datetime.now(UTC),
        )

    def many(self, count: int) -> list[ScoreSubmission]:
        return [self.next() for _ in range(count)]


class CountingPlayerDirectory:
    def __init__(self, directory: PostgresPlayerDirectory) -> None:
        self._directory = directory
        self.queries = 0

    async def usernames(self, user_ids: Sequence[int]) -> dict[int, str]:
        self.queries += 1
        return await self._directory.usernames(user_ids)


def cache_count(cache: str, outcome: str) -> float:
    value = REGISTRY.get_sample_value(
        "leaderboard_cache_requests_total", {"cache": cache, "outcome": outcome}
    )
    return value or 0.0


def compose(*args: str) -> None:
    subprocess.run(["docker", "compose", *args], check=True, capture_output=True)


@asynccontextmanager
async def paused(service: str) -> AsyncIterator[None]:
    """A frozen container keeps its TCP connections open and answers nothing: what a hung
    database looks like to its clients, the worst kind of failure for a timeout budget."""
    compose("pause", service)
    try:
        yield
    finally:
        compose("unpause", service)


class Sis4Benchmark:
    def __init__(self, config: BenchConfig) -> None:
        self._config = config
        self._settings = Settings(
            redis_url=config.redis_url,
            database_url=config.bouncer_url,
            database_replica_url=config.replica_url,
            kafka_bootstrap_servers=config.kafka,
            score_topic=config.topic,
        )
        self._calculator = ScoreCalculator(
            PeriodResolver(self._settings.game_epoch), TieBreakEncoder()
        )
        self.results: list[Result] = []
        self.backlog: dict[str, float] = {}

    async def run(self) -> None:
        redis = connect_redis(self._settings, timeout=1.0)
        producer = create_producer(self._config.kafka)
        await producer.start()
        try:
            async with (
                connect_postgres(
                    self._config.bouncer_url, self._settings, (), timeout=BATCH_TIMEOUT_SECONDS
                ) as primary,
                connect_postgres(
                    self._config.replica_url, self._settings, REPLICA_STATEMENTS
                ) as replica,
                asyncpg.create_pool(self._config.primary_url, min_size=1, max_size=1) as direct,
            ):
                log = KafkaScoreLog(producer, self._config.topic, timeout=1.0)
                await self._write_path(redis, log, primary)
                await self._batching(primary, direct)
                await self._caching(redis, log, replica)
                await self._breaker(redis, log)
                await self._backlog(redis, log, replica)
        finally:
            await producer.stop()
            await redis.aclose()

    async def _write_path(self, redis: Redis, log: KafkaScoreLog, primary: asyncpg.Pool) -> None:
        step = "1. Write path"
        guard = IdempotencyGuard(redis, self._settings.idempotency_ttl)
        board = RedisProjection(LeaderboardRepository(redis), self._calculator)
        matches = MatchFactory(f"sis4-write-{uuid.uuid4().hex[:6]}")

        async def claim(submission: ScoreSubmission) -> None:
            key = f"{submission.game_id}:{submission.match_id}"
            await guard.claim(key, submission.match_id)

        async def synchronous(_: int) -> None:
            submission = matches.next()
            await claim(submission)
            await board.apply([submission])
            await primary.execute(RECORD_SQL, *self._record_args(submission))

        async def asynchronous(_: int) -> None:
            submission = matches.next()
            await claim(submission)
            await log.publish(submission)

        for variant, send in (
            ("SIS #3: Redis + PostgreSQL in the request", synchronous),
            ("SIS #4: claim + Kafka acks=all", asynchronous),
        ):
            await self._measure(step, variant, send, self._config.requests)

    async def _batching(self, primary: asyncpg.Pool, direct: asyncpg.Pool) -> None:
        step = "2. PostgreSQL writer"
        history = PostgresMatchHistory(primary, primary)
        projection = PostgresProjection(history, self._calculator)
        matches = MatchFactory(f"sis4-batch-{uuid.uuid4().hex[:6]}")
        count, size = self._config.matches, self._config.batch_size

        per_match_runs, batch_runs, wal = [], [], {"per match": [], "batched": []}
        for _ in range(self._config.repeats):
            pending = matches.many(count)
            start = await direct.fetchval(WAL_POSITION_SQL)
            per_match_runs.append(
                await LoadRunner(self._config.concurrency).measure(
                    count,
                    lambda i, pending=pending: primary.execute(
                        RECORD_SQL, *self._record_args(pending[i])
                    ),
                )
            )
            wal["per match"].append(await direct.fetchval(WAL_SINCE_SQL, start) / count)

            pending = matches.many(count)
            batches = [pending[i : i + size] for i in range(0, count, size)]
            start = await direct.fetchval(WAL_POSITION_SQL)
            batch_runs.append(
                await LoadRunner(1).measure(
                    len(batches), lambda i, batches=batches: projection.apply(batches[i])
                )
            )
            wal["batched"].append(await direct.fetchval(WAL_SINCE_SQL, start) / count)

        self.results.append(
            Result.from_runs(
                step,
                f"one statement per match, {self._config.concurrency} concurrent",
                per_match_runs,
                note=f"{statistics.median(wal['per match']):.0f} B of WAL per match; "
                "latency = one match",
            )
        )
        self.results.append(
            Result.from_runs(
                step,
                f"one statement per batch of {size}, one consumer",
                batch_runs,
                note=f"{statistics.median(wal['batched']):.0f} B of WAL per match; "
                f"latency = one batch of {size}",
                per_sample=size,
            )
        )

    async def _caching(self, redis: Redis, log: KafkaScoreLog, replica: asyncpg.Pool) -> None:
        step = "3. GetTop"
        game = f"sis4-top-{uuid.uuid4().hex[:6]}"
        board = RedisProjection(LeaderboardRepository(redis), self._calculator)
        await board.apply(MatchFactory(game).many(LEADERBOARD_PLAYERS))
        uncached = replace(self._settings, top_cache_ttl=0.0, names_cache_ttl=0.0)
        for variant, settings in (
            ("no cache", uncached),
            ("Top-100 cache 1 s + names cache 60 s", self._settings),
        ):
            players = CountingPlayerDirectory(PostgresPlayerDirectory(replica))
            service = build_service(
                redis, log, PostgresMatchHistory(replica, replica), players, settings
            )

            def read(_: int, service: LeaderboardService = service) -> Awaitable[object]:
                return service.top(game, Window.DAILY, PAGE, 0)

            await ClosedLoopRunner(self._config.readers).measure(1, read)  # warm-up
            queries_before = players.queries
            hits_before = cache_count("top", "hit") + cache_count("top", "coalesced")
            loads_before = cache_count("top", "miss")
            runs = await self._duration_runs(read, warm_up=False)
            requests = sum(len(run.samples) for run in runs)
            seconds = sum(run.elapsed for run in runs)
            note = f"{(players.queries - queries_before) / seconds:.1f} name queries/s"
            if settings.top_cache_ttl:
                hits = cache_count("top", "hit") + cache_count("top", "coalesced") - hits_before
                loads = cache_count("top", "miss") - loads_before
                note += f"; hit ratio {hits / requests:.5f}, {loads:.0f} loads in {seconds:.0f} s"
            self.results.append(Result.from_runs(step, variant, runs, note))

    async def _breaker(self, redis: Redis, log: KafkaScoreLog) -> None:
        """PostgreSQL hangs (PgBouncer frozen). Every call runs inside the 100 ms request budget
        of the transports. Unprotected, each read waits for the database until the budget ends;
        protected, the bulkhead and then the open breaker refuse at once and GetTop is served
        from Redis without names."""
        step = "4. PostgreSQL hangs"
        game = f"sis4-breaker-{uuid.uuid4().hex[:6]}"
        await RedisProjection(LeaderboardRepository(redis), self._calculator).apply(
            MatchFactory(game).many(1_000)
        )
        base = replace(self._settings, top_cache_ttl=0.0, names_cache_ttl=0.0)
        unprotected = replace(base, breaker_failure_threshold=10**9, history_concurrency=10**9)
        for variant, settings in (
            ("no breaker, no bulkhead", unprotected),
            ("circuit breaker + bulkhead", base),
        ):
            # A fresh pool per variant: connections stuck in the previous outage stay there.
            async with connect_postgres(
                self._config.replica_url, settings, REPLICA_STATEMENTS
            ) as replica:
                service = build_service(
                    redis,
                    log,
                    PostgresMatchHistory(replica, replica),
                    PostgresPlayerDirectory(replica),
                    settings,
                )
                async with paused(PGBOUNCER_SERVICE):
                    await self._outage_runs(step, variant, service, game, settings)

    async def _outage_runs(
        self,
        step: str,
        variant: str,
        service: LeaderboardService,
        game: str,
        settings: Settings,
    ) -> None:
        """A call that ends without an answer in the budget (timeout or refusal) is counted and
        its latency kept: how long a client waits for a failure is the point of this step."""
        unanswered = 0

        async def within_budget(call: Awaitable[object]) -> None:
            nonlocal unanswered
            try:
                async with asyncio.timeout(settings.request_timeout):
                    await call
            except (TimeoutError, DependencyUnavailableError, *STORAGE_ERRORS):
                unanswered += 1

        def top(_: int) -> Awaitable[None]:
            return within_budget(service.top(game, Window.DAILY, PAGE, 0))

        def history(index: int) -> Awaitable[None]:
            return within_budget(service.history(game, 1 + index % 1_000, 20))

        for name, send in (("GetTop", top), ("GetMatchHistory", history)):
            unanswered = 0
            runs = await self._duration_runs(send, seconds=5, warm_up=False)
            calls = sum(len(run.samples) for run in runs)
            note = f"{calls - unanswered} of {calls} answered in the budget"
            self.results.append(Result.from_runs(step, f"{name}, {variant}", runs, note))

    async def _backlog(self, redis: Redis, log: KafkaScoreLog, replica: asyncpg.Pool) -> None:
        """The PostgreSQL writer is down while matches keep coming: the API does not notice
        (writes go to Kafka), the backlog waits in Kafka, and the writer catches up."""
        step = "5. Writer outage"
        service = build_service(
            redis,
            log,
            PostgresMatchHistory(replica, replica),
            PostgresPlayerDirectory(replica),
            replace(self._settings, write_rate_limit=1e9, write_burst=1e9),
        )
        matches = MatchFactory(f"sis4-backlog-{uuid.uuid4().hex[:6]}")
        compose("stop", WRITER_SERVICE)
        try:
            runs = [
                await LoadRunner(self._config.concurrency).measure(
                    self._config.matches, lambda _: service.submit_score(matches.next())
                )
            ]
            self.results.append(
                Result.from_runs(step, "SubmitScore while the PostgreSQL writer is stopped", runs)
            )
            backlog = await self._writer_lag()
        finally:
            compose("start", WRITER_SERVICE)
        started = time.perf_counter()
        while await self._writer_lag() > 0:
            await asyncio.sleep(0.2)
        caught_up = time.perf_counter() - started
        self.backlog = {
            "backlog_events": backlog,
            "catch_up_seconds": round(caught_up, 2),
            "catch_up_events_per_second": round(backlog / caught_up, 1),
        }

    async def _writer_lag(self) -> int:
        """Events on the topic not yet committed by the PostgreSQL writer's group."""
        admin = AIOKafkaAdminClient(bootstrap_servers=self._config.kafka)
        reader = AIOKafkaConsumer(bootstrap_servers=self._config.kafka)
        await admin.start()
        await reader.start()
        try:
            committed = await admin.list_consumer_group_offsets("leaderboard-postgres")
            [topic] = await admin.describe_topics([self._config.topic])
            partitions = [
                TopicPartition(self._config.topic, partition["partition"])
                for partition in topic["partitions"]
            ]
            ends = await reader.end_offsets(partitions)
            return sum(
                end - (committed[tp].offset if tp in committed else 0) for tp, end in ends.items()
            )
        finally:
            await reader.stop()
            await admin.close()

    async def _measure(
        self, step: str, variant: str, send: Callable[[int], Awaitable[object]], requests: int
    ) -> None:
        runner = LoadRunner(self._config.concurrency)
        await runner.measure(max(1, requests // 10), send)  # warm-up
        runs = [await runner.measure(requests, send) for _ in range(self._config.repeats)]
        self.results.append(Result.from_runs(step, variant, runs))

    async def _duration_runs(
        self,
        send: Callable[[int], Awaitable[object]],
        seconds: int | None = None,
        warm_up: bool = True,
    ) -> list[LoadRun]:
        runner = ClosedLoopRunner(self._config.readers)
        if warm_up:
            await runner.measure(1, send)
        return [
            await runner.measure(seconds or self._config.seconds, send)
            for _ in range(self._config.repeats)
        ]

    def _record_args(self, submission: ScoreSubmission) -> tuple[object, ...]:
        scores = self._calculator.board_scores(submission)
        return (
            submission.game_id,
            submission.match_id,
            submission.user_id,
            submission.score,
            submission.played_at,
            [period.window.value for period, _ in scores],
            [period.label for period, _ in scores],
            [composite for _, composite in scores],
        )


def write_report(config: BenchConfig, benchmark: Sis4Benchmark) -> Path:
    data = {
        "date": datetime.now(UTC).isoformat(timespec="seconds"),
        "concurrency": config.concurrency,
        "readers": config.readers,
        "repeats": f"{config.repeats} per variant; medians, p99 range over the repeats",
        "results": [asdict(result) for result in benchmark.results],
        "writer_outage": benchmark.backlog,
    }
    (config.output_dir / "sis4-bench.json").write_text(json.dumps(data, indent=2) + "\n")
    lines = [
        "# SIS #4 benchmark: caching, Kafka and resilience",
        "",
        f"- **date**: {data['date']}",
        f"- **writers**: {config.concurrency} concurrent; **readers**: {config.readers}",
        f"- **repeats**: {data['repeats']}",
        "",
        "| Step | Variant | p50, ms | p95, ms | p99, ms | p99 min / max, ms | per second "
        "| failed | note |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    lines += [
        f"| {r.step} | {r.variant} | {r.p50_ms} | {r.p95_ms} | {r.p99_ms} "
        f"| {r.p99_min_ms} / {r.p99_max_ms} | {r.rate} | {r.failed} | {r.note} |"
        for r in benchmark.results
    ]
    lines += ["", "## PostgreSQL writer outage", ""]
    lines += [f"- **{key}**: {value}" for key, value in benchmark.backlog.items()]
    path = config.output_dir / "sis4-bench.md"
    path.write_text("\n".join(lines) + "\n")
    return path


def parse_config() -> BenchConfig:
    parser = argparse.ArgumentParser(description=__doc__)
    credentials = "postgresql://leaderboard:leaderboard"
    parser.add_argument("--redis-url", default="redis://localhost:6380/0")
    parser.add_argument("--primary-url", default=f"{credentials}@localhost:5442/leaderboard")
    parser.add_argument("--bouncer-url", default=f"{credentials}@localhost:6442/leaderboard")
    parser.add_argument(
        "--replica-url", default=f"{credentials}@localhost:6442/leaderboard_replica"
    )
    parser.add_argument("--kafka", default="localhost:9094")
    parser.add_argument("--topic", default="score-events")
    parser.add_argument("--concurrency", type=int, default=16)
    parser.add_argument("--readers", type=int, default=64)
    parser.add_argument("--requests", type=int, default=3_000)
    parser.add_argument("--matches", type=int, default=20_000)
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--seconds", type=int, default=10)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--output-dir", type=Path, default=Path("results"))
    return BenchConfig(**vars(parser.parse_args()))


def main() -> None:
    config = parse_config()
    benchmark = Sis4Benchmark(config)
    asyncio.run(benchmark.run())
    print(f"report written to {write_report(config, benchmark)}")


if __name__ == "__main__":
    main()
