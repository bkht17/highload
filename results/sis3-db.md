# SIS #3 benchmark: PostgreSQL before and after each tuning step

- **date**: 2026-11-27T07:19:13+00:00
- **players**: 1000000
- **matches**: 6100000
- **days**: 61
- **concurrency**: 16
- **requests**: 2000
- **slow_requests**: 60
- **repeats**: 3 per variant; medians, p99 range over the repeats
- **fixed_rate**: 40 writes/s + 80 reads/s for 20 s

## Latency

| Step | Scenario | Variant | p50, ms | p95, ms | p99, ms | p99 min / max, ms | req/s | failed | connections on the primary |
|---|---|---|---|---|---|---|---|---|---|
| 1. Index | history | primary key only | 12900.12 | 18205.81 | 18609.7 | 17463.88 / 19967.5 | 1.3 | 0 | 37 |
| 1. Index | insert a match | primary key only | 2.15 | 3.6 | 4.8 | 3.98 / 5.89 | 6613.3 | 0 | 36 |
| 1. Index | history | + index (game_id, user_id, played_at DESC) | 2.87 | 13.18 | 30.09 | 26.54 / 45.77 | 3565.8 | 0 | 36 |
| 1. Index | insert a match | + index (game_id, user_id, played_at DESC) | 3.2 | 10.07 | 14.37 | 12.05 / 17.57 | 3711.5 | 0 | 36 |
| 2. N+1 | names of a Top-100 page | 100 queries (N+1) | 80.5 | 125.23 | 164.34 | 145.02 / 172.57 | 192.5 | 0 | 37 |
| 2. N+1 | names of a Top-100 page | one query, user_id = ANY($1) | 2.86 | 14.73 | 51.48 | 44.45 / 65.82 | 2827.6 | 0 | 36 |
| 3. Connections | history | new connection per request, direct | 201.57 | 373.54 | 522.69 | 407.62 / 597.92 | 72.5 | 0 | 52 |
| 3. Connections | history | new connection per request, PgBouncer | 63.07 | 78.52 | 99.03 | 93.25 / 101.54 | 249.0 | 0 | 36 |
| 3. Connections | history | pool, direct | 3.9 | 69.32 | 77.54 | 76.4 / 83.04 | 1345.1 | 0 | 36 |
| 3. Connections | history | pool, PgBouncer | 4.49 | 68.3 | 74.68 | 73.87 / 79.67 | 1264.3 | 0 | 36 |
| 3. Connections | 250 clients connect at once | new connection per request, direct | 4050.14 | 5417.62 | 5462.79 | 5251.68 / 7273.92 | 32.8 | 948 | 199 |
| 3. Connections | 250 clients connect at once | new connection per request, PgBouncer | 935.34 | 1688.42 | 1780.44 | 1731.9 / 1797.28 | 236.5 | 0 | 36 |
| 4. Partitioning | one day's best players | flat table | 10646.74 | 15645.27 | 17518.33 | 15064.59 / 19994.29 | 1.4 | 0 | 37 |
| 4. Partitioning | one day's best players | daily partitions | 598.94 | 1018.4 | 1309.88 | 1089.31 / 1333.6 | 25.0 | 0 | 36 |
| 4. Partitioning | history | flat table + index | 2.11 | 6.29 | 17.68 | 11.9 / 40.5 | 4845.0 | 0 | 35 |
| 4. Partitioning | history | partitions + index, lower bound only | 5.7 | 78.28 | 90.47 | 78.7 / 98.02 | 839.7 | 0 | 35 |
| 4. Partitioning | history | partitions + index, both bounds | 4.56 | 75.14 | 84.68 | 79.36 / 91.24 | 1057.7 | 0 | 35 |
| 4. Partitioning | insert a match | flat table + index | 3.6 | 13.94 | 27.1 | 21.26 / 34.62 | 3041.7 | 0 | 35 |
| 4. Partitioning | insert a match | partitions + index | 2.23 | 5.96 | 8.29 | 3.29 / 12.02 | 5582.5 | 0 | 35 |
| 5. Read replica | writes: record a match | saturation, reads on the primary | 25.07 | 96.83 | 119.36 | 93.01 / 247.75 | 324.1 | 0 | 37 |
| 5. Read replica | reads: history and names | saturation, reads on the primary | 29.32 | 95.86 | 117.69 | 94.69 / 187.62 | 683.0 | 0 | 37 |
| 5. Read replica | writes: record a match | saturation, reads on the replica | 8.22 | 30.28 | 47.09 | 42.29 / 119.92 | 1356.9 | 0 | 37 |
| 5. Read replica | reads: history and names | saturation, reads on the replica | 23.29 | 104.96 | 176.44 | 175.34 / 216.85 | 697.1 | 0 | 37 |
| 5. Read replica | writes: record a match | 40 writes/s + 80 reads/s, reads on the primary | 4.49 | 9.2 | 158.25 | 12.98 / 160.51 | 40.0 | 0 | 37 |
| 5. Read replica | reads: history and names | 40 writes/s + 80 reads/s, reads on the primary | 5.41 | 11.36 | 31.67 | 17.46 / 104.52 | 80.0 | 0 | 37 |
| 5. Read replica | writes: record a match | 40 writes/s + 80 reads/s, reads on the replica | 4.25 | 7.76 | 13.75 | 13.61 / 19.95 | 40.0 | 0 | 36 |
| 5. Read replica | reads: history and names | 40 writes/s + 80 reads/s, reads on the replica | 5.38 | 10.39 | 19.34 | 15.6 / 20.81 | 80.0 | 0 | 36 |

## One-off operations

| Step | Action | Variant | duration, ms | WAL written, MB |
|---|---|---|---|---|
| 1. Index | build the index | 6.1M rows | 15601.8 | 214.99 |
| 4. Partitioning | remove the oldest day | flat table: DELETE | 2762.9 | 13.59 |
| 4. Partitioning | remove the oldest day | daily partitions: DROP | 64.4 | 0.21 |

## Replication lag during the mixed load

| Variant | median, ms | max, ms |
|---|---|---|
| saturation, reads on the primary | 8.36 | 229.916 |
| saturation, reads on the replica | 674.04 | 1143.176 |
| 40 writes/s + 80 reads/s, reads on the primary | 0.9 | 280.764 |
| 40 writes/s + 80 reads/s, reads on the replica | 0.91 | 8.336 |

## Top statements by total time (pg_stat_statements)

| calls | mean, ms | total, ms | query |
|---|---|---|---|
| 12383 | 176.37 | 2184036 | `SELECT match_id, score, played_at FROM baseline.score_events WHERE game_id = $1 AND user_id = $2 AND played_at` |
| 183 | 10594.96 | 1938878 | `SELECT user_id, max(score) AS best FROM baseline.score_events WHERE game_id = $1 AND played_at >= $2 AND playe` |
| 38802 | 9.20 | 356863 | `SELECT match_id, score, played_at FROM score_events WHERE game_id = $1 AND user_id = $2 AND played_at >= $3 AN` |
| 64 | 3244.33 | 207637 | `WITH RECURSIVE typeinfo_tree( oid, ns, name, kind, basetype, elemtype, elemdelim, range_subtype, attrtypoids, ` |
| 183 | 573.74 | 104994 | `SELECT user_id, max(score) AS best FROM score_events WHERE game_id = $1 AND played_at >= $2 AND played_at < $3` |
| 12300 | 5.90 | 72627 | `SELECT user_id, username FROM players WHERE user_id = ANY($1::bigint[])` |
| 6100 | 8.75 | 53394 | `SELECT match_id, score, played_at FROM score_events WHERE game_id = $1 AND user_id = $2 AND played_at >= $3 OR` |
| 9200 | 3.99 | 36754 | `WITH event AS ( INSERT INTO score_events (game_id, match_id, user_id, score, played_at) VALUES ($1, $2, $3, $4` |
