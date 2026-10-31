# SIS #2 benchmark: gRPC vs REST/JSON

- **date**: 2026-10-31T03:40:43+00:00
- **python**: 3.14.6
- **machine**: Darwin arm64
- **players**: 50000
- **requests_per_series**: 5000
- **concurrency**: 32
- **warmup**: 500

## Latency (client-side, ms)

| Scenario | Protocol | p50 | p95 | p99 | mean | throughput, req/s | failed |
|---|---|---|---|---|---|---|---|
| SubmitScore | gRPC (HTTP/2, protobuf) | 6.08 | 6.72 | 8.25 | 6.11 | 5164.7 | 0 |
| SubmitScore | REST (HTTP/1.1, JSON) | 39.59 | 187.27 | 311.63 | 59.86 | 519.7 | 0 |
| GetTop(100) | gRPC (HTTP/2, protobuf) | 24.81 | 30.33 | 47.26 | 25.74 | 1230.9 | 0 |
| GetTop(100) | REST (HTTP/1.1, JSON) | 38.2 | 170.87 | 265.62 | 56.86 | 546.5 | 0 |
| GetStanding(±5) | gRPC (HTTP/2, protobuf) | 9.73 | 10.65 | 17.21 | 9.95 | 3186.8 | 0 |
| GetStanding(±5) | REST (HTTP/1.1, JSON) | 28.46 | 120.89 | 183.84 | 41.78 | 742.1 | 0 |

## Payload size (message body, bytes)

| Message | Protobuf | JSON | JSON / Protobuf |
|---|---|---|---|
| SubmitScore request | 44 | 98 | 2.23x |
| GetTop(100) response | 1174 | 4193 | 3.57x |
| GetStanding(±5) response | 150 | 523 | 3.49x |
