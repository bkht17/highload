# SIS #3 benchmark: PostgreSQL before and after each tuning step

- **date**: 2026-11-27T18:58:58+00:00
- **players**: 1000000
- **matches**: 6100000
- **days**: 61
- **concurrency**: 16
- **requests**: 2000
- **slow_requests**: 60
- **database**: leaderboard_bench
- **repeats**: 3 per variant; medians, p99 range over the repeats
- **saturation**: 16 writers + 32 readers for 10 s, started and stopped together
- **fixed_rate**: 40 writes/s + 80 reads/s for 20 s

## Latency

| Step | Scenario | Variant | p50, ms | p95, ms | p99, ms | p99 min / max, ms | req/s | failed | connections on the primary |
|---|---|---|---|---|---|---|---|---|---|
| 1. Index | history | primary key only | 12263.96 | 17852.15 | 19722.63 | 18627.2 / 20335.76 | 1.3 | 0 | 36 |
| 1. Index | insert a match | primary key only | 2.09 | 3.8 | 5.97 | 5.59 / 29.05 | 5440.8 | 0 | 36 |
| 1. Index | history | + index (game_id, user_id, played_at DESC) | 2.66 | 6.92 | 41.07 | 25.06 / 45.54 | 3791.1 | 0 | 36 |
| 1. Index | insert a match | + index (game_id, user_id, played_at DESC) | 2.82 | 7.95 | 10.85 | 5.87 / 20.75 | 4205.3 | 0 | 36 |
| 2. N+1 | names of a Top-100 page | 100 queries (N+1) | 70.42 | 110.64 | 152.28 | 129.76 / 157.43 | 207.3 | 0 | 36 |
| 2. N+1 | names of a Top-100 page | one query, user_id = ANY($1) | 2.74 | 5.78 | 41.59 | 36.16 / 45.65 | 3663.3 | 0 | 36 |
| 3. Connections | history | new connection per request, direct | 216.83 | 388.46 | 478.78 | 397.45 / 3002.6 | 64.8 | 0 | 52 |
| 3. Connections | history | new connection per request, PgBouncer | 120.67 | 208.58 | 440.24 | 143.61 / 488.66 | 120.2 | 0 | 36 |
| 3. Connections | history | pool, direct | 6.6 | 79.83 | 87.12 | 86.86 / 92.87 | 770.1 | 0 | 32 |
| 3. Connections | history | pool, PgBouncer | 4.96 | 71.08 | 78.95 | 78.42 / 79.18 | 1108.5 | 0 | 32 |
| 3. Connections | 250 clients connect at once | new connection per request, direct | 5037.17 | 7353.07 | 7446.15 | 5873.14 / 9535.77 | 28.7 | 845 | 199 |
| 3. Connections | 250 clients connect at once | new connection per request, PgBouncer | 980.51 | 1708.98 | 1785.53 | 1781.12 / 1983.83 | 220.3 | 0 | 36 |
| 4. Partitioning | one day's best players | flat table | 11079.86 | 15456.49 | 16949.7 | 14693.3 / 17133.45 | 1.5 | 0 | 36 |
| 4. Partitioning | one day's best players | daily partitions | 691.3 | 1279.7 | 1339.28 | 1071.15 / 1775.67 | 21.5 | 0 | 36 |
| 4. Partitioning | history | flat table + index | 2.21 | 4.93 | 29.11 | 25.7 / 29.37 | 5051.2 | 0 | 36 |
| 4. Partitioning | history | partitions + index, lower bound only | 5.7 | 77.74 | 88.23 | 87.27 / 93.9 | 844.3 | 0 | 36 |
| 4. Partitioning | history | partitions + index, both bounds | 4.57 | 70.8 | 78.18 | 76.08 / 80.99 | 1165.1 | 0 | 36 |
| 4. Partitioning | insert a match | flat table + index | 3.51 | 6.29 | 10.04 | 8.65 / 10.8 | 4062.0 | 0 | 36 |
| 4. Partitioning | insert a match | partitions + index | 2.31 | 4.29 | 7.07 | 3.76 / 7.85 | 5722.3 | 0 | 36 |
| 5. Read replica | writes: record a match | saturation, reads on the primary | 72.63 | 108.07 | 169.47 | 116.95 / 207.22 | 241.9 | 0 | 37 |
| 5. Read replica | reads: history and names | saturation, reads on the primary | 24.13 | 96.94 | 110.22 | 103.93 / 201.79 | 659.6 | 0 | 37 |
| 5. Read replica | writes: record a match | saturation, reads on the replica | 3.4 | 19.93 | 41.59 | 35.87 / 42.88 | 2506.8 | 0 | 37 |
| 5. Read replica | reads: history and names | saturation, reads on the replica | 68.69 | 169.31 | 233.21 | 215.42 / 250.41 | 503.0 | 0 | 37 |
| 5. Read replica | writes: record a match | 40 writes/s + 80 reads/s, reads on the primary | 4.44 | 9.82 | 126.43 | 17.53 / 351.76 | 40.0 | 0 | 37 |
| 5. Read replica | reads: history and names | 40 writes/s + 80 reads/s, reads on the primary | 5.23 | 11.42 | 60.58 | 19.85 / 333.53 | 80.0 | 0 | 37 |
| 5. Read replica | writes: record a match | 40 writes/s + 80 reads/s, reads on the replica | 4.85 | 8.43 | 14.97 | 11.92 / 129.84 | 40.0 | 0 | 37 |
| 5. Read replica | reads: history and names | 40 writes/s + 80 reads/s, reads on the replica | 5.37 | 8.9 | 15.43 | 13.76 / 24.99 | 80.0 | 0 | 37 |

## One-off operations

| Step | Action | Variant | duration, ms | WAL written, MB |
|---|---|---|---|---|
| 1. Index | build the index | 6.1M rows | 18844.5 | 214.53 |
| 4. Partitioning | remove the oldest day (100 000 rows) | flat table: DELETE | 525.2 | 13.47 |
| 4. Partitioning | remove the oldest day (100 000 rows) | daily partitions: DROP | 95.3 | 0.07 |

## Replication lag during the mixed load

| Variant | median, ms | max, ms |
|---|---|---|
| saturation, reads on the primary | 8.62 | 105.476 |
| saturation, reads on the replica | 9506.55 | 22097.064 |
| 40 writes/s + 80 reads/s, reads on the primary | 0.99 | 188.653 |
| 40 writes/s + 80 reads/s, reads on the replica | 1.04 | 1231.634 |

## Top statements by total time (pg_stat_statements)

| calls | mean, ms | total, ms | query |
|---|---|---|---|
| 12383 | 176.43 | 2184701 | `SELECT match_id, score, played_at FROM baseline.score_events WHERE game_id = $1 AND user_id = $2 AND played_at` |
| 183 | 9958.59 | 1822422 | `SELECT user_id, max(score) AS best FROM baseline.score_events WHERE game_id = $1 AND played_at >= $2 AND playe` |
| 47362 | 10.36 | 490712 | `SELECT match_id, score, played_at FROM score_events WHERE game_id = $1 AND user_id = $2 AND played_at >= $3 AN` |
| 64 | 4228.22 | 270606 | `WITH RECURSIVE typeinfo_tree( oid, ns, name, kind, basetype, elemtype, elemdelim, range_subtype, attrtypoids, ` |
| 20759 | 6.69 | 138965 | `SELECT user_id, username FROM players WHERE user_id = ANY($1::bigint[])` |
| 183 | 651.00 | 119132 | `SELECT user_id, max(score) AS best FROM score_events WHERE game_id = $1 AND played_at >= $2 AND played_at < $3` |
| 89006 | 1.32 | 117192 | `WITH event AS ( INSERT INTO score_events (game_id, match_id, user_id, score, played_at) VALUES ($1, $2, $3, $4` |
| 6100 | 6.67 | 40682 | `SELECT match_id, score, played_at FROM score_events WHERE game_id = $1 AND user_id = $2 AND played_at >= $3 OR` |
