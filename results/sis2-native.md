# SIS #2 benchmark: native load generators (server-side view)

- **requests per series**: 5000
- **concurrency**: 32

| Scenario | Protocol | p50, ms | p95, ms | p99, ms | throughput, req/s | failed |
|---|---|---|---|---|---|---|
| GetTop(100) | gRPC (ghz, 1 HTTP/2 connection) | 24.31 | 32.84 | 48.04 | 1256.5 | 0 |
| GetTop(100) | REST (oha, HTTP/1.1 keep-alive) | 24.82 | 33.66 | 51.95 | 1224.2 | 0 |
| GetStanding(±5) | gRPC (ghz, 1 HTTP/2 connection) | 10.17 | 11.0 | 19.41 | 3061.2 | 0 |
| GetStanding(±5) | REST (oha, HTTP/1.1 keep-alive) | 9.72 | 13.9 | 21.18 | 3077.0 | 0 |
| SubmitScore (replay) | gRPC (ghz, 1 HTTP/2 connection) | 5.69 | 9.03 | 13.34 | 5107.8 | 0 |
| SubmitScore (replay) | REST (oha, HTTP/1.1 keep-alive) | 5.8 | 10.71 | 22.16 | 4725.7 | 0 |
