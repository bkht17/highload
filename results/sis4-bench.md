# SIS #4 benchmark: caching, Kafka and resilience

- **date**: 2026-12-04T08:56:33+00:00
- **writers**: 16 concurrent; **readers**: 64
- **repeats**: 3 per variant; medians, p99 range over the repeats

| Step | Variant | p50, ms | p95, ms | p99, ms | p99 min / max, ms | per second | failed | note |
|---|---|---|---|---|---|---|---|---|
| 1. Write path | SIS #3: Redis + PostgreSQL in the request | 5.61 | 11.72 | 14.68 | 12.483 / 22.227 | 2342.3 | 0 |  |
| 1. Write path | SIS #4: claim + Kafka acks=all | 3.28 | 10.83 | 16.92 | 6.324 / 30.45 | 2885.0 | 0 |  |
| 2. PostgreSQL writer | one statement per match, 16 concurrent | 2.59 | 4.64 | 8.76 | 6.158 / 9.468 | 5316.2 | 0 | 718 B of WAL per match; latency = one match |
| 2. PostgreSQL writer | one statement per batch of 500, one consumer | 30.21 | 47.78 | 88.65 | 63.55 / 95.032 | 14455.6 | 0 | 681 B of WAL per match; latency = one batch of 500 |
| 3. GetTop | no cache | 53.91 | 64.88 | 90.32 | 81.988 / 106.1 | 1157.6 | 122 | 778.0 name queries/s |
| 3. GetTop | Top-100 cache 1 s + names cache 60 s | 0.0 | 0.0 | 0.0 | 0.003 / 0.003 | 396342.5 | 0 | 0.0 name queries/s; hit ratio 1.00000, 30 loads in 30 s |
| 4. PostgreSQL hangs | GetTop, no breaker, no bulkhead | 83.39 | 97.03 | 107.98 | 106.112 / 115.776 | 744.9 | 0 | 10883 of 11266 answered in the budget |
| 4. PostgreSQL hangs | GetMatchHistory, no breaker, no bulkhead | 81.17 | 86.53 | 92.75 | 89.594 / 95.731 | 771.7 | 0 | 0 of 11732 answered in the budget |
| 4. PostgreSQL hangs | GetTop, circuit breaker + bulkhead | 29.8 | 120.12 | 145.93 | 145.082 / 151.302 | 1674.8 | 0 | 23640 of 25556 answered in the budget |
| 4. PostgreSQL hangs | GetMatchHistory, circuit breaker + bulkhead | 0.01 | 0.01 | 0.01 | 0.007 / 0.013 | 157903.2 | 0 | 0 of 2419998 answered in the budget |
| 5. Writer outage | SubmitScore while the PostgreSQL writer is stopped | 1.91 | 3.13 | 5.87 | 5.872 / 5.872 | 6580.5 | 0 |  |

## PostgreSQL writer outage

- **backlog_events**: 20000
- **catch_up_seconds**: 2.69
- **catch_up_events_per_second**: 7434.3
