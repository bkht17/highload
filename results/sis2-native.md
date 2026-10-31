# SIS #2 benchmark: native load generators (server-side view)

- **date**: 2026-10-31T03:48:02+00:00
- **tools**: ghz 0.121.0, oha 1.16.0
- **players**: 50000
- **repeats**: 3 per series, alternating protocols; values are medians, plus the lowest and highest p99 of the repeats
- **saturation**: 5000 requests, 32 in flight
- **fixed rate**: 50% of the lower saturation throughput of the two protocols, for 15 s, open loop
- **warm-up**: 500 requests per scenario and protocol

## Saturation

| Scenario | Protocol | target req/s | p50, ms | p95, ms | p99, ms | p99 min / max, ms | throughput, req/s | failed |
|---|---|---|---|---|---|---|---|---|
| GetTop(100) | gRPC (ghz, 1 HTTP/2 connection) | — | 24.77 | 29.8 | 42.54 | 36.42 / 48.09 | 1245.3 | 0 |
| GetTop(100) | REST (oha, HTTP/1.1 keep-alive) | — | 25.7 | 38.38 | 58.16 | 43.44 / 86.27 | 1173.4 | 0 |
| GetStanding(±5) | gRPC (ghz, 1 HTTP/2 connection) | — | 9.78 | 10.41 | 12.11 | 10.72 / 12.48 | 3232.8 | 0 |
| GetStanding(±5) | REST (oha, HTTP/1.1 keep-alive) | — | 9.91 | 13.46 | 19.64 | 11.68 / 31.93 | 2986.2 | 0 |
| SubmitScore (new match) | gRPC (ghz, 1 HTTP/2 connection) | — | 6.3 | 8.45 | 9.68 | 9.43 / 12.31 | 4833.5 | 0 |
| SubmitScore (new match) | REST (oha, HTTP/1.1 keep-alive) | — | 6.34 | 8.74 | 11.75 | 8.05 / 13.21 | 4715.8 | 0 |
| SubmitScore (replay) | gRPC (ghz, 1 HTTP/2 connection) | — | 6.43 | 10.4 | 15.68 | 7.77 / 24.15 | 4586.0 | 0 |
| SubmitScore (replay) | REST (oha, HTTP/1.1 keep-alive) | — | 7.14 | 7.77 | 8.9 | 8.29 / 22.06 | 4368.2 | 0 |

## Fixed rate

| Scenario | Protocol | target req/s | p50, ms | p95, ms | p99, ms | p99 min / max, ms | throughput, req/s | failed |
|---|---|---|---|---|---|---|---|---|
| GetTop(100) | gRPC (ghz, 1 HTTP/2 connection) | 586 | 1.24 | 4.25 | 37.23 | 4.35 / 343.7 | 585.9 | 2 |
| GetTop(100) | REST (oha, HTTP/1.1 keep-alive) | 586 | 1.14 | 2.07 | 12.54 | 12.52 / 72.64 | 585.7 | 0 |
| GetStanding(±5) | gRPC (ghz, 1 HTTP/2 connection) | 1493 | 0.5 | 0.74 | 3.75 | 2.85 / 52.74 | 1492.9 | 0 |
| GetStanding(±5) | REST (oha, HTTP/1.1 keep-alive) | 1493 | 0.96 | 3.02 | 19.7 | 5.56 / 250.49 | 1492.7 | 0 |
| SubmitScore (new match) | gRPC (ghz, 1 HTTP/2 connection) | 2357 | 0.4 | 2.74 | 19.7 | 18.02 / 21.45 | 2356.9 | 0 |
| SubmitScore (new match) | REST (oha, HTTP/1.1 keep-alive) | 2357 | 1.03 | 1.85 | 18.33 | 6.32 / 68.52 | 2356.0 | 0 |
| SubmitScore (replay) | gRPC (ghz, 1 HTTP/2 connection) | 2184 | 0.38 | 1.25 | 12.44 | 6.12 / 17.87 | 2183.9 | 0 |
| SubmitScore (replay) | REST (oha, HTTP/1.1 keep-alive) | 2184 | 1.0 | 3.74 | 37.91 | 26.06 / 143.47 | 2183.7 | 0 |
