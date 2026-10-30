"""Server-side comparison with native load generators: ghz for gRPC and oha for HTTP/1.1.

The Python clients in run_benchmark.py add their own overhead (httpx especially), so this script
measures both servers with compiled tools that cost almost nothing on the client side.
ghz multiplexes all concurrent calls over one HTTP/2 connection; oha opens one HTTP/1.1
connection per concurrent request — that difference is the protocol difference being measured.
"""

import argparse
import json
import subprocess
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

PROTO_ROOT = Path("proto")
PROTO_FILE = PROTO_ROOT / "leaderboard/v1/leaderboard.proto"
SERVICE = "leaderboard.v1.LeaderboardService"
REPLAY_MATCH_ID = "native-replay"
STANDING_USER_ID = 777


@dataclass(frozen=True, slots=True)
class NativeConfig:
    grpc_target: str
    rest_url: str
    game_id: str
    requests: int
    concurrency: int
    output_dir: Path


@dataclass(frozen=True, slots=True)
class NativeResult:
    scenario: str
    protocol: str
    p50_ms: float
    p95_ms: float
    p99_ms: float
    throughput_rps: float
    failed: int


@dataclass(frozen=True, slots=True)
class HttpCall:
    method: str
    path: str
    body: str | None = None
    headers: tuple[str, ...] = ()


class GhzRunner:
    def __init__(self, config: NativeConfig) -> None:
        self._config = config

    def run(self, scenario: str, method: str, payload: dict[str, object]) -> NativeResult:
        command = [
            "ghz", "--insecure",
            "--proto", str(PROTO_FILE), "--import-paths", str(PROTO_ROOT),
            "--call", f"{SERVICE}.{method}",
            "--data", json.dumps(payload),
            "--total", str(self._config.requests),
            "--concurrency", str(self._config.concurrency),
            "--connections", "1",
            "--format", "json",
            self._config.grpc_target,
        ]  # fmt: skip
        report = json.loads(subprocess.run(command, capture_output=True, check=True).stdout)
        percentiles = {
            row["percentage"]: row["latency"] / 1e6 for row in report["latencyDistribution"]
        }
        succeeded = report["statusCodeDistribution"].get("OK", 0)
        return NativeResult(
            scenario=scenario,
            protocol="gRPC (ghz, 1 HTTP/2 connection)",
            p50_ms=round(percentiles[50], 2),
            p95_ms=round(percentiles[95], 2),
            p99_ms=round(percentiles[99], 2),
            throughput_rps=round(report["rps"], 1),
            failed=report["count"] - succeeded,
        )


class OhaRunner:
    def __init__(self, config: NativeConfig) -> None:
        self._config = config

    def run(self, scenario: str, call: HttpCall) -> NativeResult:
        command = [
            "oha", "--no-tui", "--output-format", "json",
            "-n", str(self._config.requests),
            "-c", str(self._config.concurrency),
            "-m", call.method,
        ]  # fmt: skip
        for header in call.headers:
            command += ["-H", header]
        if call.body is not None:
            command += ["-d", call.body]
        command.append(f"{self._config.rest_url}{call.path}")

        report = json.loads(subprocess.run(command, capture_output=True, check=True).stdout)
        percentiles = report["latencyPercentiles"]
        succeeded = sum(
            count
            for status, count in report["statusCodeDistribution"].items()
            if status.startswith("2")
        )
        return NativeResult(
            scenario=scenario,
            protocol="REST (oha, HTTP/1.1 keep-alive)",
            p50_ms=round(percentiles["p50"] * 1000, 2),
            p95_ms=round(percentiles["p95"] * 1000, 2),
            p99_ms=round(percentiles["p99"] * 1000, 2),
            throughput_rps=round(report["summary"]["requestsPerSec"], 1),
            failed=self._config.requests - succeeded,
        )


class NativeBenchmark:
    def __init__(self, config: NativeConfig) -> None:
        self._config = config
        self._ghz = GhzRunner(config)
        self._oha = OhaRunner(config)

    def run(self) -> list[NativeResult]:
        game_id = self._config.game_id
        played_at = (datetime.now(UTC) - timedelta(minutes=1)).isoformat(timespec="seconds")
        submit_body = {"user_id": STANDING_USER_ID, "score": 4820, "played_at": played_at}
        submit_message = {"game_id": game_id, "match_id": REPLAY_MATCH_ID, **submit_body}
        leaderboard_path = f"/v1/games/{game_id}/leaderboards/daily"

        return [
            self._ghz.run(
                "GetTop(100)",
                "GetTop",
                {"game_id": game_id, "window": "WINDOW_DAILY", "limit": 100},
            ),
            self._oha.run("GetTop(100)", HttpCall("GET", f"{leaderboard_path}?limit=100&offset=0")),
            self._ghz.run(
                "GetStanding(±5)",
                "GetPlayerStanding",
                {
                    "game_id": game_id,
                    "window": "WINDOW_DAILY",
                    "user_id": STANDING_USER_ID,
                    "around": 5,
                },
            ),
            self._oha.run(
                "GetStanding(±5)",
                HttpCall("GET", f"{leaderboard_path}/players/{STANDING_USER_ID}?around=5"),
            ),
            # The same match_id every time: after the first call both servers take the replay
            # path (idempotency lookup), so the work per request is identical for both protocols.
            self._ghz.run("SubmitScore (replay)", "SubmitScore", submit_message),
            self._oha.run(
                "SubmitScore (replay)",
                HttpCall(
                    "POST",
                    f"/v1/games/{game_id}/scores",
                    body=json.dumps(submit_body),
                    headers=(
                        f"Idempotency-Key: {REPLAY_MATCH_ID}",
                        "Content-Type: application/json",
                    ),
                ),
            ),
        ]


def write_report(config: NativeConfig, results: list[NativeResult]) -> Path:
    config.output_dir.mkdir(parents=True, exist_ok=True)
    (config.output_dir / "sis2-native.json").write_text(
        json.dumps([asdict(result) for result in results], indent=2)
    )
    lines = [
        "# SIS #2 benchmark: native load generators (server-side view)",
        "",
        f"- **requests per series**: {config.requests}",
        f"- **concurrency**: {config.concurrency}",
        "",
        "| Scenario | Protocol | p50, ms | p95, ms | p99, ms | throughput, req/s | failed |",
        "|---|---|---|---|---|---|---|",
    ]
    lines += [
        f"| {r.scenario} | {r.protocol} | {r.p50_ms} | {r.p95_ms} | {r.p99_ms} "
        f"| {r.throughput_rps} | {r.failed} |"
        for r in results
    ]
    report = config.output_dir / "sis2-native.md"
    report.write_text("\n".join(lines) + "\n")
    return report


def parse_config() -> NativeConfig:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--grpc-target", default="localhost:50051")
    parser.add_argument("--rest-url", default="http://127.0.0.1:8000")
    parser.add_argument("--game-id", default="bench")
    parser.add_argument("--requests", type=int, default=5_000)
    parser.add_argument("--concurrency", type=int, default=32)
    parser.add_argument("--output-dir", type=Path, default=Path("results"))
    return NativeConfig(**vars(parser.parse_args()))


def main() -> None:
    config = parse_config()
    results = NativeBenchmark(config).run()
    for result in results:
        print(
            f"{result.scenario:<22} {result.protocol:<34} p50={result.p50_ms} p99={result.p99_ms}"
        )
    print(f"report written to {write_report(config, results)}")


if __name__ == "__main__":
    main()
