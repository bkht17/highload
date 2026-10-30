# SIS #2 benchmark: gRPC vs REST/JSON

- **date**: 2026-10-30T06:50:37+00:00
- **python**: 3.14.6
- **machine**: Darwin arm64
- **players**: 50000
- **requests_per_series**: 5000
- **concurrency**: 32
- **warmup**: 500

## Latency (client-side, ms)

| Scenario | Protocol | p50 | p95 | p99 | mean | throughput, req/s |
|---|---|---|---|---|---|---|
| SubmitScore | gRPC (HTTP/2, protobuf) | 11.18 | 15.22 | 25.93 | 11.81 | 2687.1 |
| SubmitScore | REST (HTTP/1.1, JSON) | 38.68 | 173.2 | 286.66 | 57.81 | 538.5 |
| GetTop(100) | gRPC (HTTP/2, protobuf) | 24.89 | 38.62 | 47.91 | 26.93 | 1180.1 |
| GetTop(100) | REST (HTTP/1.1, JSON) | 31.88 | 128.71 | 208.06 | 45.93 | 677.2 |
| GetStanding(±5) | gRPC (HTTP/2, protobuf) | 10.01 | 12.52 | 20.58 | 10.35 | 3058.9 |
| GetStanding(±5) | REST (HTTP/1.1, JSON) | 30.53 | 127.51 | 199.38 | 44.69 | 694.1 |

## Payload size (message body, bytes)

| Message | Protobuf | JSON | JSON / Protobuf |
|---|---|---|---|
| SubmitScore request | 44 | 68 | 1.55x |
| GetTop(100) response | 1174 | 4193 | 3.57x |
| GetStanding(±5) response | 150 | 523 | 3.49x |
