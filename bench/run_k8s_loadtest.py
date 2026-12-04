"""SIS #4: the k6 ramp against the API in kind, with the cluster sampled along the way.

k6 (bench/k8s/loadtest.js) writes every request to a CSV; meanwhile this script samples every
5 s the HorizontalPodAutoscaler (replicas, CPU utilisation), the CPU of every pod
(metrics-server) and the lag of both consumer groups (their /metrics). Both are joined into one
timeline, aggregated per window: what the clients saw next to what the cluster did, which is
what a bottleneck analysis needs. Needs `make k8s-cluster k8s-up`.
"""

import argparse
import csv
import gzip
import json
import statistics
import subprocess
import threading
import time
from collections import defaultdict
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path

NAMESPACE = "leaderboard"
SAMPLE_SECONDS = 5
COMPONENTS = ("leaderboard-api", "redis", "postgres", "kafka", "redis-updater", "pg-writer")
CONSUMERS = ("redis-updater", "pg-writer")
READ_LAG = (
    "import urllib.request;"
    "print(sum(float(l.split()[-1]) for l in urllib.request.urlopen("
    "'http://localhost:9100/metrics').read().decode().splitlines()"
    " if l.startswith('leaderboard_consumer_lag{')))"
)


@dataclass(slots=True)
class ClusterSample:
    seconds: float
    api_pods: int
    hpa_desired: int
    hpa_cpu_percent: int | None
    cpu_millicores: dict[str, int] = field(default_factory=dict)
    consumer_lag: dict[str, float] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class Window:
    start: int
    requests_per_second: float
    p50_ms: float
    p95_ms: float
    p99_ms: float
    errors_percent: float
    api_pods: int
    hpa_cpu_percent: int | None
    cpu_millicores: dict[str, int]
    consumer_lag: dict[str, float]


def kubectl(*args: str) -> str:
    return subprocess.run(
        ["kubectl", "-n", NAMESPACE, *args], check=True, capture_output=True, text=True
    ).stdout


class ClusterSampler(threading.Thread):
    def __init__(self, started: float) -> None:
        super().__init__(daemon=True)
        self._origin = started
        self._stop = threading.Event()
        self.samples: list[ClusterSample] = []

    def stop(self) -> None:
        self._stop.set()
        self.join()

    def run(self) -> None:
        while not self._stop.is_set():
            try:
                self.samples.append(self._sample())
            except subprocess.CalledProcessError as error:
                print(f"sample skipped: {error.stderr.strip()}")
            self._stop.wait(SAMPLE_SECONDS)

    def _sample(self) -> ClusterSample:
        hpa = json.loads(kubectl("get", "hpa", "leaderboard-api", "-o", "json"))
        status = hpa["status"]
        cpu_percent = next(
            (
                metric["resource"]["current"].get("averageUtilization")
                for metric in status.get("currentMetrics") or []
                if metric.get("type") == "Resource"
            ),
            None,
        )
        sample = ClusterSample(
            seconds=round(time.monotonic() - self._origin, 1),
            api_pods=status.get("currentReplicas", 0),
            hpa_desired=status.get("desiredReplicas", 0),
            hpa_cpu_percent=cpu_percent,
        )
        for line in kubectl("top", "pods", "--no-headers").splitlines():
            pod, cpu, _ = line.split()
            # Longest name first: a redis-updater pod also starts with "redis".
            component = next(
                (
                    name
                    for name in sorted(COMPONENTS, key=len, reverse=True)
                    if pod.startswith(name)
                ),
                pod,
            )
            sample.cpu_millicores[component] = sample.cpu_millicores.get(component, 0) + int(
                cpu.removesuffix("m")
            )
        for consumer in CONSUMERS:
            lag = kubectl("exec", f"deploy/{consumer}", "--", "python", "-c", READ_LAG)
            sample.consumer_lag[consumer] = float(lag)
        return sample


def run_k6(
    base_rate: int, peak_rate: int, minute_seconds: int, csv_path: Path, summary_path: Path
) -> None:
    subprocess.run(
        [
            "k6",
            "run",
            "--quiet",
            f"--out=csv={csv_path}",
            f"--summary-export={summary_path}",
            f"--env=BASE_RATE={base_rate}",
            f"--env=PEAK_RATE={peak_rate}",
            f"--env=MINUTE_SECONDS={minute_seconds}",
            "loadtest.js",
        ],
        cwd=Path(__file__).parent / "k8s",
        check=True,
    )


def read_requests(csv_path: Path) -> tuple[float, list[tuple[float, float, bool]]]:
    """(first timestamp, [(timestamp, duration ms, ok)]) of every gRPC call after setup."""
    calls = []
    with gzip.open(csv_path, "rt") as handle:
        for row in csv.DictReader(handle):
            if row["metric_name"] != "grpc_req_duration" or row.get("group") == "::setup":
                continue
            calls.append(
                (float(row["timestamp"]), float(row["metric_value"]), row["status"] == "0")
            )
    calls.sort()
    return calls[0][0], calls


def build_timeline(
    calls: list[tuple[float, float, bool]],
    first: float,
    samples: list[ClusterSample],
    k6_offset: float,
    window: int,
) -> list[Window]:
    """Calls grouped per window of `window` seconds, each joined with the last cluster sample
    taken in that window. k6_offset: seconds between the sampler's start and k6's first call."""
    grouped: dict[int, list[tuple[float, bool]]] = defaultdict(list)
    for timestamp, duration, ok in calls:
        grouped[int((timestamp - first) // window) * window].append((duration, ok))
    timeline = []
    for start in sorted(grouped):
        durations = [duration for duration, _ in grouped[start]]
        cut_points = statistics.quantiles(durations, n=100, method="inclusive")
        in_window = [
            sample for sample in samples if start <= sample.seconds - k6_offset < start + window
        ] or [min(samples, key=lambda s: abs(s.seconds - k6_offset - start))]
        sample = in_window[-1]
        timeline.append(
            Window(
                start=start,
                requests_per_second=round(len(durations) / window, 1),
                p50_ms=round(cut_points[49], 2),
                p95_ms=round(cut_points[94], 2),
                p99_ms=round(cut_points[98], 2),
                errors_percent=round(
                    100 * sum(not ok for _, ok in grouped[start]) / len(durations), 2
                ),
                api_pods=sample.api_pods,
                hpa_cpu_percent=sample.hpa_cpu_percent,
                cpu_millicores=sample.cpu_millicores,
                consumer_lag=sample.consumer_lag,
            )
        )
    return timeline


def write_report(
    output_dir: Path, timeline: list[Window], summary: dict, samples: list[ClusterSample]
) -> Path:
    data = {
        "date": datetime.now(UTC).isoformat(timespec="seconds"),
        "k6_summary": summary["metrics"].get("grpc_req_duration", {}),
        "checks": summary["metrics"].get("checks", {}),
        "dropped_iterations": summary["metrics"].get("dropped_iterations", {}),
        "timeline": [asdict(window) for window in timeline],
        "cluster_samples": [asdict(sample) for sample in samples],
    }
    (output_dir / "sis4-k8s.json").write_text(json.dumps(data, indent=2) + "\n")
    lines = [
        "# SIS #4 load test: kind cluster, HPA on the gRPC API",
        "",
        f"- **date**: {data['date']}",
        f"- **calls**: {data['k6_summary']}",
        f"- **checks**: {data['checks']}",
        f"- **dropped iterations** (k6 had no free VU): {data['dropped_iterations']}",
        "",
        "| t, s | req/s | p50, ms | p95, ms | p99, ms | errors, % | API pods | HPA CPU, % "
        "| CPU, millicores (api / redis / postgres / kafka / updater / writer) "
        "| lag (updater / writer) |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for window in timeline:
        cpu = " / ".join(str(window.cpu_millicores.get(name, 0)) for name in COMPONENTS)
        lag = " / ".join(f"{window.consumer_lag.get(name, 0):.0f}" for name in CONSUMERS)
        lines.append(
            f"| {window.start} | {window.requests_per_second} | {window.p50_ms} "
            f"| {window.p95_ms} | {window.p99_ms} | {window.errors_percent} "
            f"| {window.api_pods} | {window.hpa_cpu_percent} | {cpu} | {lag} |"
        )
    path = output_dir / "sis4-k8s.md"
    path.write_text("\n".join(lines) + "\n")
    return path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-rate", type=int, default=300)
    parser.add_argument("--peak-rate", type=int, default=3000)
    parser.add_argument("--window", type=int, default=15)
    parser.add_argument("--minute-seconds", type=int, default=60, help="shorter for a dry run")
    parser.add_argument("--work-dir", type=Path, default=Path("/tmp"))
    parser.add_argument("--output-dir", type=Path, default=Path("results"))
    args = parser.parse_args()

    csv_path = args.work_dir / "k6-sis4.csv.gz"
    summary_path = args.work_dir / "k6-sis4-summary.json"
    started = time.monotonic()
    sampler = ClusterSampler(started)
    sampler.start()
    try:
        run_k6(
            args.base_rate,
            args.peak_rate,
            args.minute_seconds,
            csv_path.resolve(),
            summary_path.resolve(),
        )
    finally:
        sampler.stop()
        # Kept on disk first: the samples cannot be taken again once the run is over.
        samples_path = args.work_dir / "k6-sis4-cluster.json"
        samples_path.write_text(json.dumps([asdict(sample) for sample in sampler.samples]))
    first, calls = read_requests(csv_path)
    # The CSV carries wall-clock timestamps; the sampler counts from its own start.
    k6_offset = first - (time.time() - (time.monotonic() - started))
    timeline = build_timeline(calls, first, sampler.samples, k6_offset, args.window)
    summary = json.loads(summary_path.read_text())
    print(f"report written to {write_report(args.output_dir, timeline, summary, sampler.samples)}")


if __name__ == "__main__":
    main()
