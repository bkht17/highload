"""Measures latency and payload size of the gRPC API against the REST/JSON baseline.

Both servers must already be running against the same Redis (see README, "Benchmark").
The script seeds one leaderboard, then sends identical scenarios through GrpcLeaderboardClient
and RestLeaderboardClient, so only the protocol differs between the two series.

The clients run with one attempt and a generous timeout: this script measures latency, so a
slow request must be recorded as slow, not cut off and retried.
"""

import argparse
import asyncio
import json
import platform
import random
import statistics
import time
from collections.abc import Awaitable, Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import NamedTuple

import grpc
import httpx

from leaderboard.clients.base import LeaderboardClient
from leaderboard.clients.grpc_client import GrpcLeaderboardClient
from leaderboard.clients.rest_client import RestLeaderboardClient
from leaderboard.clients.retry import RetryPolicy
from leaderboard.domain import ScoreSubmission, Window
from leaderboard.transport.grpc_mapping import WINDOW_TO_PROTO, submission_to_proto
from leaderboard.transport.rest_schemas import SubmitScoreBody
from leaderboard.v1 import leaderboard_pb2 as pb
from leaderboard.v1 import leaderboard_pb2_grpc as pb_grpc

SEED_CONCURRENCY = 64
MAX_SEED_SCORE = 100_000
MEASURE_ONLY = RetryPolicy(max_attempts=1, attempt_timeout=10.0, total_timeout=10.0)
# Seeding only prepares data, so a transient failure is retried instead of aborting the run.
SEED_RETRIES = RetryPolicy(max_attempts=5, attempt_timeout=5.0, total_timeout=30.0)
PROTOCOL_LABELS = {"grpc": "gRPC (HTTP/2, protobuf)", "rest": "REST (HTTP/1.1, JSON)"}


@dataclass(frozen=True, slots=True)
class BenchmarkConfig:
    grpc_target: str
    rest_url: str
    game_id: str
    players: int
    requests: int
    concurrency: int
    warmup: int
    output_dir: Path


@dataclass(frozen=True, slots=True)
class LatencyStats:
    scenario: str
    protocol: str
    requests: int
    p50_ms: float
    p95_ms: float
    p99_ms: float
    mean_ms: float
    throughput_rps: float
    failed: int

    @classmethod
    def from_run(cls, scenario: str, protocol: str, run: "LoadRun") -> "LatencyStats":
        p50_ms, p95_ms, p99_ms = percentiles_ms(run.samples)
        return cls(
            scenario=scenario,
            protocol=protocol,
            requests=len(run.samples),
            p50_ms=p50_ms,
            p95_ms=p95_ms,
            p99_ms=p99_ms,
            mean_ms=round(statistics.fmean(run.samples) * 1000, 2),
            throughput_rps=round(len(run.samples) / run.elapsed, 1),
            failed=run.failed,
        )


def percentiles_ms(samples: list[float]) -> tuple[float, float, float]:
    """p50, p95 and p99 of latencies given in seconds, in milliseconds."""
    cut_points = statistics.quantiles(samples, n=100, method="inclusive")
    p50, p95, p99 = cut_points[49], cut_points[94], cut_points[98]
    return round(p50 * 1000, 2), round(p95 * 1000, 2), round(p99 * 1000, 2)


@dataclass(frozen=True, slots=True)
class PayloadSize:
    message: str
    protobuf_bytes: int
    json_bytes: int

    @property
    def json_to_protobuf_ratio(self) -> float:
        return round(self.json_bytes / self.protobuf_bytes, 2)


class LoadRun(NamedTuple):
    samples: list[float]  # latencies of the successful calls, seconds
    failed: int
    elapsed: float


class LoadRunner:
    """Sends `requests` calls with at most `concurrency` of them in flight at once.

    A failed call is counted, not raised: under saturation the server sheds some requests
    (its time budget), and that is part of the result rather than a reason to stop.
    """

    def __init__(self, concurrency: int) -> None:
        self._concurrency = concurrency

    async def measure(self, requests: int, send: Callable[[int], Awaitable[object]]) -> LoadRun:
        slots = asyncio.Semaphore(self._concurrency)
        samples: list[float] = []
        started = time.perf_counter()
        outcomes = await asyncio.gather(
            *(self._timed_call(slots, samples, send, index) for index in range(requests))
        )
        return LoadRun(samples, outcomes.count(False), time.perf_counter() - started)

    @staticmethod
    async def _timed_call(
        slots: asyncio.Semaphore,
        samples: list[float],
        send: Callable[[int], Awaitable[object]],
        index: int,
    ) -> bool:
        async with slots:
            started = time.perf_counter()
            try:
                await send(index)
            except Exception:
                return False
            samples.append(time.perf_counter() - started)
            return True


class Scenarios:
    """The three calls the leaderboard serves, parameterised by request index."""

    def __init__(self, game_id: str, players: int, run_id: str) -> None:
        self._game_id = game_id
        self._players = players
        self._run_id = run_id
        self._rng = random.Random(7)

    def all(self) -> dict[str, Callable[[LeaderboardClient, str, int], Awaitable[object]]]:
        return {
            "SubmitScore": self.submit,
            "GetTop(100)": self.top,
            "GetStanding(±5)": self.standing,
        }

    def submit(self, client: LeaderboardClient, protocol: str, index: int) -> Awaitable[object]:
        return client.submit_score(
            ScoreSubmission(
                game_id=self._game_id,
                match_id=f"bench-{self._run_id}-{protocol}-{index}",
                user_id=self._player(index),
                score=self._rng.randint(0, MAX_SEED_SCORE),
                played_at=datetime.now(UTC),
            )
        )

    def top(self, client: LeaderboardClient, protocol: str, index: int) -> Awaitable[object]:
        return client.top(self._game_id, Window.DAILY, limit=100, offset=0)

    def standing(self, client: LeaderboardClient, protocol: str, index: int) -> Awaitable[object]:
        return client.standing(self._game_id, Window.DAILY, self._player(index), around=5)

    def _player(self, index: int) -> int:
        return index % self._players + 1


class PayloadProbe:
    """Sends one request of each kind and counts the bytes of the message bodies."""

    def __init__(self, config: BenchmarkConfig) -> None:
        self._config = config

    async def measure(self) -> list[PayloadSize]:
        submission = ScoreSubmission(
            game_id=self._config.game_id,
            match_id=f"probe-{int(time.time())}",
            user_id=1,
            score=4820,
            played_at=datetime.now(UTC),
        )
        grpc_sizes = await self._protobuf_sizes(submission)
        json_sizes = await self._json_sizes(submission)
        return [
            PayloadSize(message, grpc_sizes[message], json_sizes[message]) for message in grpc_sizes
        ]

    async def _protobuf_sizes(self, submission: ScoreSubmission) -> dict[str, int]:
        game_id, daily = self._config.game_id, WINDOW_TO_PROTO[Window.DAILY]
        async with grpc.aio.insecure_channel(self._config.grpc_target) as channel:
            stub = pb_grpc.LeaderboardServiceStub(channel)
            submit_request = submission_to_proto(submission)
            top = await stub.GetTop(pb.GetTopRequest(game_id=game_id, window=daily, limit=100))
            standing = await stub.GetPlayerStanding(
                pb.GetPlayerStandingRequest(game_id=game_id, window=daily, user_id=1, around=5)
            )
        return {
            "SubmitScore request": submit_request.ByteSize(),
            "GetTop(100) response": top.ByteSize(),
            "GetStanding(±5) response": standing.ByteSize(),
        }

    async def _json_sizes(self, submission: ScoreSubmission) -> dict[str, int]:
        game_id = self._config.game_id
        body = SubmitScoreBody(
            match_id=submission.match_id,
            user_id=submission.user_id,
            score=submission.score,
            played_at=submission.played_at,
        )
        async with httpx.AsyncClient(base_url=self._config.rest_url) as http:
            top = await http.get(f"/v1/games/{game_id}/leaderboards/daily", params={"limit": 100})
            standing = await http.get(
                f"/v1/games/{game_id}/leaderboards/daily/players/1", params={"around": 5}
            )
        return {
            "SubmitScore request": len(body.model_dump_json()),
            "GetTop(100) response": len(top.content),
            "GetStanding(±5) response": len(standing.content),
        }


class Benchmark:
    def __init__(self, config: BenchmarkConfig) -> None:
        self._config = config
        self._runner = LoadRunner(config.concurrency)
        self._scenarios = Scenarios(config.game_id, config.players, run_id=str(int(time.time())))

    async def run(self) -> tuple[list[LatencyStats], list[PayloadSize]]:
        await seed_leaderboard(self._config.grpc_target, self._config.game_id, self._config.players)
        clients: dict[str, LeaderboardClient] = {
            "grpc": GrpcLeaderboardClient(self._config.grpc_target, MEASURE_ONLY),
            "rest": RestLeaderboardClient(self._config.rest_url, MEASURE_ONLY),
        }
        latencies = []
        try:
            for scenario_name, scenario in self._scenarios.all().items():
                for protocol, client in clients.items():
                    latencies.append(await self._measure(scenario_name, scenario, protocol, client))
        finally:
            for client in clients.values():
                await client.close()
        payloads = await PayloadProbe(self._config).measure()
        return latencies, payloads

    async def _measure(
        self,
        scenario_name: str,
        scenario: Callable[[LeaderboardClient, str, int], Awaitable[object]],
        protocol: str,
        client: LeaderboardClient,
    ) -> LatencyStats:
        await self._runner.measure(self._config.warmup, partial(scenario, client, f"{protocol}-w"))
        run = await self._runner.measure(self._config.requests, partial(scenario, client, protocol))
        stats = LatencyStats.from_run(scenario_name, PROTOCOL_LABELS[protocol], run)
        print(
            f"{scenario_name:<18} {protocol:<24} p50={stats.p50_ms}ms p99={stats.p99_ms}ms "
            f"failed={stats.failed}"
        )
        return stats


async def seed_leaderboard(grpc_target: str, game_id: str, players: int) -> None:
    """Fills today's leaderboard through the API, so the data looks like production.

    Seeding is idempotent: on a second run every match_id is a replay and nothing changes.
    """
    rng = random.Random(42)
    scores = [rng.randint(0, MAX_SEED_SCORE) for _ in range(players)]
    # A fixed moment keeps the payload, and so the fingerprint, the same on every run today.
    start_of_day = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    client = GrpcLeaderboardClient(grpc_target, SEED_RETRIES)

    def submit(index: int) -> Awaitable[object]:
        return client.submit_score(
            ScoreSubmission(
                game_id=game_id,
                match_id=f"seed-{index + 1}",
                user_id=index + 1,
                score=scores[index],
                played_at=start_of_day,
            )
        )

    try:
        run = await LoadRunner(SEED_CONCURRENCY).measure(players, submit)
    finally:
        await client.close()
    if run.failed:
        raise RuntimeError(f"seeding failed for {run.failed} of {players} players")


class ReportWriter:
    def __init__(self, config: BenchmarkConfig) -> None:
        self._config = config

    def write(self, latencies: list[LatencyStats], payloads: list[PayloadSize]) -> Path:
        self._config.output_dir.mkdir(parents=True, exist_ok=True)
        environment = {
            "date": datetime.now(UTC).isoformat(timespec="seconds"),
            "python": platform.python_version(),
            "machine": f"{platform.system()} {platform.machine()}",
            "players": self._config.players,
            "requests_per_series": self._config.requests,
            "concurrency": self._config.concurrency,
            "warmup": self._config.warmup,
        }
        raw = {
            "environment": environment,
            "latency": [asdict(stats) for stats in latencies],
            "payload": [asdict(size) for size in payloads],
        }
        (self._config.output_dir / "sis2-benchmark.json").write_text(json.dumps(raw, indent=2))
        report = self._config.output_dir / "sis2-benchmark.md"
        report.write_text(self._markdown(environment, latencies, payloads))
        return report

    @staticmethod
    def _markdown(
        environment: dict[str, object], latencies: list[LatencyStats], payloads: list[PayloadSize]
    ) -> str:
        lines = ["# SIS #2 benchmark: gRPC vs REST/JSON", ""]
        lines += [f"- **{key}**: {value}" for key, value in environment.items()]
        lines += [
            "",
            "## Latency (client-side, ms)",
            "",
            "| Scenario | Protocol | p50 | p95 | p99 | mean | throughput, req/s | failed |",
            "|---|---|---|---|---|---|---|---|",
        ]
        lines += [
            f"| {s.scenario} | {s.protocol} | {s.p50_ms} | {s.p95_ms} | {s.p99_ms} "
            f"| {s.mean_ms} | {s.throughput_rps} | {s.failed} |"
            for s in latencies
        ]
        lines += [
            "",
            "## Payload size (message body, bytes)",
            "",
            "| Message | Protobuf | JSON | JSON / Protobuf |",
            "|---|---|---|---|",
        ]
        lines += [
            f"| {p.message} | {p.protobuf_bytes} | {p.json_bytes} | {p.json_to_protobuf_ratio}x |"
            for p in payloads
        ]
        return "\n".join(lines) + "\n"


def parse_config() -> BenchmarkConfig:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--grpc-target", default="localhost:50051")
    parser.add_argument("--rest-url", default="http://localhost:8000")
    parser.add_argument("--game-id", default="bench")
    parser.add_argument("--players", type=int, default=50_000)
    parser.add_argument("--requests", type=int, default=5_000)
    parser.add_argument("--concurrency", type=int, default=32)
    parser.add_argument("--warmup", type=int, default=500)
    parser.add_argument("--output-dir", type=Path, default=Path("results"))
    args = parser.parse_args()
    return BenchmarkConfig(**vars(args))


async def main() -> None:
    config = parse_config()
    latencies, payloads = await Benchmark(config).run()
    report = ReportWriter(config).write(latencies, payloads)
    print(f"report written to {report}")


if __name__ == "__main__":
    asyncio.run(main())
