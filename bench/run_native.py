"""Server-side comparison with native load generators: ghz for gRPC and oha for HTTP/1.1.

The Python clients in run_benchmark.py add their own overhead (httpx especially), so this script
measures both servers with compiled tools that cost almost nothing on the client side.
ghz multiplexes all concurrent calls over one HTTP/2 connection; oha keeps one HTTP/1.1
connection per concurrent request — that difference is the protocol difference being measured.

Every scenario is measured in two modes, each repeated and reported as the median:
- saturation: closed loop, `concurrency` requests always in flight. Gives the capacity
  (req/s), but latency there is mostly queueing: p50 ≈ concurrency / throughput (Little's law).
- fixed rate: open loop at `rate_share` of the lower of the two capacities. Requests are sent
  on schedule whether or not earlier ones have finished (ghz --async, oha --latency-correction),
  so the latency is what a caller sees at a realistic load, without coordinated omission.
"""

import argparse
import asyncio
import json
import random
import statistics
import subprocess
import tempfile
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import NamedTuple

from run_benchmark import MAX_SEED_SCORE, seed_leaderboard

PROTO_ROOT = Path("proto")
PROTO_FILE = PROTO_ROOT / "leaderboard/v1/leaderboard.proto"
SERVICE = "leaderboard.v1.LeaderboardService"
REPLAY_MATCH_ID = "native-replay"
STANDING_USER_ID = 777
GRPC_LABEL = "gRPC (ghz, 1 HTTP/2 connection)"
REST_LABEL = "REST (oha, HTTP/1.1 keep-alive)"
# oha picks body lines at random, with repetition. With 50 lines per request about 1% of the
# "new match" requests repeat an earlier match_id and take the cheaper replay path.
BODY_LINES_PER_REQUEST = 50


@dataclass(frozen=True, slots=True)
class NativeConfig:
    grpc_target: str
    rest_url: str
    game_id: str
    players: int
    requests: int
    concurrency: int
    warmup: int
    repeats: int
    rate_share: float
    rate_seconds: int
    output_dir: Path


class Load(NamedTuple):
    requests: int
    concurrency: int
    rate: int | None  # None: closed loop, as fast as the server answers


class Measurement(NamedTuple):
    p50_ms: float
    p95_ms: float
    p99_ms: float
    throughput_rps: float
    failed: int


@dataclass(frozen=True, slots=True)
class NativeResult:
    mode: str
    scenario: str
    protocol: str
    target_rps: int | None
    p50_ms: float
    p95_ms: float
    p99_ms: float
    p99_min_ms: float
    p99_max_ms: float
    throughput_rps: float
    failed: int

    @classmethod
    def median_of(
        cls,
        mode: str,
        scenario: str,
        protocol: str,
        target_rps: int | None,
        runs: list[Measurement],
    ) -> "NativeResult":
        def median(values: list[float]) -> float:
            return round(statistics.median(values), 2)

        p99s = [run.p99_ms for run in runs]
        return cls(
            mode=mode,
            scenario=scenario,
            protocol=protocol,
            target_rps=target_rps,
            p50_ms=median([run.p50_ms for run in runs]),
            p95_ms=median([run.p95_ms for run in runs]),
            p99_ms=median(p99s),
            p99_min_ms=round(min(p99s), 2),
            p99_max_ms=round(max(p99s), 2),
            throughput_rps=round(statistics.median([run.throughput_rps for run in runs]), 1),
            failed=sum(run.failed for run in runs),
        )


@dataclass(frozen=True, slots=True)
class HttpCall:
    method: str
    path: str
    body: str | None = None
    body_lines: Path | None = None
    headers: tuple[str, ...] = ()


class GhzRunner:
    def __init__(self, config: NativeConfig) -> None:
        self._config = config

    def run(self, method: str, payload: dict[str, object], load: Load) -> Measurement:
        command = [
            "ghz", "--insecure",
            "--proto", str(PROTO_FILE), "--import-paths", str(PROTO_ROOT),
            "--call", f"{SERVICE}.{method}",
            "--data", json.dumps(payload),
            "--total", str(load.requests),
            "--concurrency", str(load.concurrency),
            "--connections", "1",
            "--format", "json",
        ]  # fmt: skip
        if load.rate is not None:
            command += ["--rps", str(load.rate), "--async"]
        command.append(self._config.grpc_target)

        report = json.loads(subprocess.run(command, capture_output=True, check=True).stdout)
        # ghz reports no latency distribution when not a single call succeeded, e.g. the server
        # is down. Such a series has no latency to report, so the run stops with ghz's own errors.
        if not report["latencyDistribution"]:
            raise RuntimeError(f"every {method} call failed: {report['errorDistribution']}")
        percentiles = {
            row["percentage"]: row["latency"] / 1e6 for row in report["latencyDistribution"]
        }
        succeeded = report["statusCodeDistribution"].get("OK", 0)
        return Measurement(
            p50_ms=percentiles[50],
            p95_ms=percentiles[95],
            p99_ms=percentiles[99],
            throughput_rps=report["rps"],
            failed=report["count"] - succeeded,
        )


class OhaRunner:
    def __init__(self, config: NativeConfig) -> None:
        self._config = config

    def run(self, call: HttpCall, load: Load) -> Measurement:
        command = [
            "oha", "--no-tui", "--output-format", "json",
            "-n", str(load.requests),
            "-c", str(load.concurrency),
            "-m", call.method,
        ]  # fmt: skip
        if load.rate is not None:
            command += ["-q", str(load.rate), "--latency-correction"]
        for header in call.headers:
            command += ["-H", header]
        if call.body is not None:
            command += ["-d", call.body]
        if call.body_lines is not None:
            command += ["-Z", str(call.body_lines)]
        command.append(f"{self._config.rest_url}{call.path}")

        report = json.loads(subprocess.run(command, capture_output=True, check=True).stdout)
        percentiles = report["latencyPercentiles"]
        succeeded = sum(
            count
            for status, count in report["statusCodeDistribution"].items()
            if status.startswith("2")
        )
        return Measurement(
            p50_ms=percentiles["p50"] * 1000,
            p95_ms=percentiles["p95"] * 1000,
            p99_ms=percentiles["p99"] * 1000,
            throughput_rps=report["summary"]["requestsPerSec"],
            failed=load.requests - succeeded,
        )


type ProtocolRun = Callable[[Load, str], Measurement]


class NativeBenchmark:
    def __init__(self, config: NativeConfig, workdir: Path) -> None:
        self._config = config
        self._workdir = workdir
        self._ghz = GhzRunner(config)
        self._oha = OhaRunner(config)
        self._run_id = str(int(time.time()))
        self._played_at = (datetime.now(UTC) - timedelta(minutes=1)).isoformat(timespec="seconds")
        self._leaderboard_path = f"/v1/games/{config.game_id}/leaderboards/daily"

    def run(self) -> list[NativeResult]:
        results = []
        for scenario, grpc_run, rest_run in self._scenarios():
            protocols = {GRPC_LABEL: grpc_run, REST_LABEL: rest_run}
            for run in protocols.values():
                run(Load(self._config.warmup, self._config.concurrency, rate=None), "warmup")

            saturation_load = Load(self._config.requests, self._config.concurrency, rate=None)
            saturated = self._repeat(scenario, "saturation", protocols, saturation_load)
            results += saturated

            capacity = min(result.throughput_rps for result in saturated)
            rate = max(1, int(capacity * self._config.rate_share))
            fixed_load = Load(rate * self._config.rate_seconds, self._config.concurrency, rate)
            results += self._repeat(scenario, "fixed rate", protocols, fixed_load)
        return results

    def _repeat(
        self, scenario: str, mode: str, protocols: dict[str, ProtocolRun], load: Load
    ) -> list[NativeResult]:
        """Alternates the protocols run by run, so a drift of the machine affects both alike."""
        runs: dict[str, list[Measurement]] = {protocol: [] for protocol in protocols}
        for repeat in range(self._config.repeats):
            for protocol, run in protocols.items():
                runs[protocol].append(run(load, f"{mode.replace(' ', '-')}-{repeat}"))
        results = [
            NativeResult.median_of(mode, scenario, protocol, load.rate, measurements)
            for protocol, measurements in runs.items()
        ]
        for result in results:
            print(
                f"{mode:<11} {scenario:<22} {result.protocol:<32} "
                f"p50={result.p50_ms} p99={result.p99_ms} rps={result.throughput_rps}"
            )
        return results

    def _scenarios(self) -> list[tuple[str, ProtocolRun, ProtocolRun]]:
        return [
            ("GetTop(100)", self._grpc_top, self._rest_top),
            ("GetStanding(±5)", self._grpc_standing, self._rest_standing),
            ("SubmitScore (new match)", self._grpc_new_match, self._rest_new_match),
            ("SubmitScore (replay)", self._grpc_replay, self._rest_replay),
        ]

    def _grpc_top(self, load: Load, _: str) -> Measurement:
        payload = {"game_id": self._config.game_id, "window": "WINDOW_DAILY", "limit": 100}
        return self._ghz.run("GetTop", payload, load)

    def _rest_top(self, load: Load, _: str) -> Measurement:
        return self._oha.run(HttpCall("GET", f"{self._leaderboard_path}?limit=100&offset=0"), load)

    def _grpc_standing(self, load: Load, _: str) -> Measurement:
        payload = {
            "game_id": self._config.game_id,
            "window": "WINDOW_DAILY",
            "user_id": STANDING_USER_ID,
            "around": 5,
        }
        return self._ghz.run("GetPlayerStanding", payload, load)

    def _rest_standing(self, load: Load, _: str) -> Measurement:
        path = f"{self._leaderboard_path}/players/{STANDING_USER_ID}?around=5"
        return self._oha.run(HttpCall("GET", path), load)

    def _grpc_new_match(self, load: Load, tag: str) -> Measurement:
        """ghz fills the templates per request; proto3 JSON accepts int64 values as strings."""
        payload = {
            "game_id": self._config.game_id,
            "match_id": f"native-{self._run_id}-{tag}-{{{{.RequestNumber}}}}",
            "user_id": f"{{{{randomInt 1 {self._config.players}}}}}",
            "score": f"{{{{randomInt 0 {MAX_SEED_SCORE}}}}}",
            "played_at": self._played_at,
        }
        return self._ghz.run("SubmitScore", payload, load)

    def _rest_new_match(self, load: Load, tag: str) -> Measurement:
        bodies = self._workdir / f"bodies-{tag}.jsonl"
        rng = random.Random()
        with bodies.open("w") as file:
            for index in range(load.requests * BODY_LINES_PER_REQUEST):
                body = {
                    "match_id": f"native-{self._run_id}-{tag}-rest-{index}",
                    "user_id": rng.randint(1, self._config.players),
                    "score": rng.randint(0, MAX_SEED_SCORE),
                    "played_at": self._played_at,
                }
                file.write(json.dumps(body) + "\n")
        call = HttpCall(
            "POST",
            f"/v1/games/{self._config.game_id}/scores",
            body_lines=bodies,
            headers=("Content-Type: application/json",),
        )
        try:
            return self._oha.run(call, load)
        finally:
            bodies.unlink()

    def _grpc_replay(self, load: Load, _: str) -> Measurement:
        """The same match_id every time: after the first call it is an idempotency lookup."""
        payload = {
            "game_id": self._config.game_id,
            "match_id": REPLAY_MATCH_ID,
            **self._replay_body(),
        }
        return self._ghz.run("SubmitScore", payload, load)

    def _rest_replay(self, load: Load, _: str) -> Measurement:
        call = HttpCall(
            "POST",
            f"/v1/games/{self._config.game_id}/scores",
            body=json.dumps({"match_id": REPLAY_MATCH_ID, **self._replay_body()}),
            headers=(f"Idempotency-Key: {REPLAY_MATCH_ID}", "Content-Type: application/json"),
        )
        return self._oha.run(call, load)

    def _replay_body(self) -> dict[str, object]:
        return {"user_id": STANDING_USER_ID, "score": 4820, "played_at": self._played_at}


def tool_version(command: str) -> str:
    """ghz prints its version to stderr, oha to stdout."""
    completed = subprocess.run([command, "--version"], capture_output=True, text=True)
    output = (completed.stdout or completed.stderr).strip()
    return output.splitlines()[0] if output else "unknown"


def write_report(config: NativeConfig, results: list[NativeResult]) -> Path:
    config.output_dir.mkdir(parents=True, exist_ok=True)
    (config.output_dir / "sis2-native.json").write_text(
        json.dumps([asdict(result) for result in results], indent=2)
    )
    lines = [
        "# SIS #2 benchmark: native load generators (server-side view)",
        "",
        f"- **date**: {datetime.now(UTC).isoformat(timespec='seconds')}",
        f"- **tools**: ghz {tool_version('ghz')}, {tool_version('oha')}",
        f"- **players**: {config.players}",
        f"- **repeats**: {config.repeats} per series, alternating protocols; "
        "values are medians, plus the lowest and highest p99 of the repeats",
        f"- **saturation**: {config.requests} requests, {config.concurrency} in flight",
        f"- **fixed rate**: {config.rate_share:.0%} of the lower saturation throughput of the "
        f"two protocols, for {config.rate_seconds} s, open loop",
        f"- **warm-up**: {config.warmup} requests per scenario and protocol",
    ]
    for mode in ("saturation", "fixed rate"):
        lines += [
            "",
            f"## {mode.capitalize()}",
            "",
            "| Scenario | Protocol | target req/s | p50, ms | p95, ms | p99, ms "
            "| p99 min / max, ms | throughput, req/s | failed |",
            "|---|---|---|---|---|---|---|---|---|",
        ]
        lines += [
            f"| {r.scenario} | {r.protocol} | {r.target_rps or '—'} | {r.p50_ms} | {r.p95_ms} "
            f"| {r.p99_ms} | {r.p99_min_ms} / {r.p99_max_ms} | {r.throughput_rps} | {r.failed} |"
            for r in results
            if r.mode == mode
        ]
    report = config.output_dir / "sis2-native.md"
    report.write_text("\n".join(lines) + "\n")
    return report


def parse_config() -> NativeConfig:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--grpc-target", default="localhost:50051")
    parser.add_argument("--rest-url", default="http://127.0.0.1:8000")
    parser.add_argument("--game-id", default="bench")
    parser.add_argument("--players", type=int, default=50_000)
    parser.add_argument("--requests", type=int, default=5_000)
    parser.add_argument("--concurrency", type=int, default=32)
    parser.add_argument("--warmup", type=int, default=500)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--rate-share", type=float, default=0.5)
    # Long enough that one short stall of the machine (a Redis snapshot fork, the OS scheduler)
    # touches far fewer than 1% of the requests and so cannot become the p99 by itself.
    parser.add_argument("--rate-seconds", type=int, default=15)
    parser.add_argument("--output-dir", type=Path, default=Path("results"))
    return NativeConfig(**vars(parser.parse_args()))


def main() -> None:
    config = parse_config()
    asyncio.run(seed_leaderboard(config.grpc_target, config.game_id, config.players))
    with tempfile.TemporaryDirectory() as workdir:
        results = NativeBenchmark(config, Path(workdir)).run()
    print(f"report written to {write_report(config, results)}")


if __name__ == "__main__":
    main()
