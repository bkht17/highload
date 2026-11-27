# Game Leaderboard — SIS #3: Database tuning

The leaderboard of SIS #1 and SIS #2 kept everything in Redis. SIS #3 adds **PostgreSQL** as the
system of record, designs its schema and indexes for the service's own queries, and tunes it
with **partitioning, a streaming read replica and connection pooling (PgBouncer)**. Every change
is measured before and after on the same queries, with `EXPLAIN ANALYZE` of both.

- Design (SIS #1): [Game Leaderboard — System Design](https://claude.ai/artifact/2uf3mRdtTTXF3ME17yWmmc)
- Protocol (SIS #2): [docs/sis2-protocol.md](docs/sis2-protocol.md): gRPC vs REST, idempotency,
  timeouts, retries
- Measurements: [results/sis3-db.md](results/sis3-db.md), plans in [results/sis3-plans/](results/sis3-plans/)

## Results at a glance

Medians of 3 runs each, 16 concurrent clients, 1M players and 6.1M matches
([full table](results/sis3-db.md), method in section 7).

| Change | Measured on | Before | After | Gain |
|---|---|---|---|---|
| Index `(game_id, user_id, played_at DESC)` | a player's last 20 matches | p50 12.9 s, p99 18.6 s (full scan) | p50 2.87 ms, p99 30.1 ms | ×4 500 p50, ×620 p99 |
| One `= ANY($1)` query instead of N+1 | names of a Top-100 page | p50 80.5 ms, p99 164 ms | p50 2.86 ms, p99 51.5 ms | ×28 p50, ×3.2 p99 |
| Connection pool (asyncpg) + PgBouncer | history query | new connection per request: p50 202 ms, p99 523 ms | pool via PgBouncer: p50 4.49 ms, p99 74.7 ms | ×45 p50, ×7 p99 |
| PgBouncer | 250 clients connecting at once | 948 of 1 500 refused (`too many clients`) | 0 refused, 36 server connections | no errors |
| Daily partitions | best players of one day | p50 10.6 s, p99 17.5 s | p50 599 ms, p99 1.31 s | ×18 p50, ×13 p99 |
| Daily partitions | removing one day (retention) | `DELETE`: 2.76 s, 13.6 MB WAL | `DROP`: 64 ms, 0.21 MB WAL | ×43 time, ×65 less WAL |
| Read replica | 40 writes/s + 80 reads/s | write p99 158 ms | write p99 13.8 ms | ×11 p99 |
| Read replica | the same mix at saturation | 324 writes/s | 1 357 writes/s | ×4.2 throughput |

What the tuning **costs** is measured too: the history index slows inserts (p99 4.8 → 14.4 ms,
−44 % throughput), and the partitioned history query is slower than a flat table with the same
index (p50 4.56 vs 2.11 ms). Both are explained below.

## 1. What PostgreSQL stores, and why PostgreSQL

Redis answers every ranking query, but it is memory and can be lost or rebuilt. SIS #1 therefore
already had a durable layer under it: Cassandra for the match history and PostgreSQL for profiles.
SIS #3 moves the match history and the best results into **PostgreSQL** too:

- the course instructor's rule is that sharding comes last. Cassandra was chosen in SIS #1 for its
  built-in sharding; a single PostgreSQL primary with daily partitions, replicas and a pooler
  covers the history without it (capacity in section 9);
- one database for profiles, history and best results keeps names, history and rankings
  consistent with each other and gives transactions, joins and `EXPLAIN`.

| Table | Rows | Written | Read by |
|---|---|---|---|
| `players` | one per player | registration (outside this service) | names next to ranks (`GetTop`, `GetPlayerStanding`) |
| `score_events` | one per accepted match, partitioned by day | every `SubmitScore` | `GetMatchHistory` (new), retention, reports |
| `best_scores` | best result per player × window × period | every `SubmitScore` (only if higher) | rebuilding Redis after a loss |

```mermaid
flowchart LR
    GS["Game servers"] -- "gRPC SubmitScore" --> SVC
    GW["API gateway"] -- "gRPC GetTop, GetPlayerStanding,<br/>GetMatchHistory" --> SVC["Leaderboard service<br/>N processes"]
    SVC -- "rankings, match_id check<br/>(Lua script)" --> R[("Redis")]
    SVC -- "writes and reads,<br/>pool of 20 per process" --> PB["PgBouncer<br/>transaction pooling"]
    PB -- "db leaderboard:<br/>20 server connections" --> P[("PostgreSQL primary")]
    PB -- "db leaderboard_replica:<br/>20 server connections" --> REP[("Hot-standby replica")]
    P -- "WAL streaming, async" --> REP
```

Writes go to the primary, reads (names, history) to the replica; the service only chooses a
database name, PgBouncer knows the servers.

## 2. Schema and indexes, derived from the queries

[`db/schema.sql`](db/schema.sql) is the whole schema. Every index exists for a query of the
service, and nothing else is indexed:

| Query (code) | How often | Access path | Index |
|---|---|---|---|
| Record a match: insert the event, raise three best results ([`history.py`](src/leaderboard/history.py), `RECORD_SQL`) | every write, 60K/s peak in SIS #1 | insert + 3 upserts by key | the primary keys, nothing more |
| A player's last 20 matches of 30 days (`RECENT_SQL`) | profile screen | `game_id = ? AND user_id = ? AND played_at` in a range, newest first, `LIMIT 20` | `(game_id, user_id, played_at DESC)` on `score_events` |
| Names of a Top-100 page ([`players.py`](src/leaderboard/players.py), `USERNAMES_SQL`) | every `GetTop` / `GetPlayerStanding` | 100 keys at once: `user_id = ANY($1)` | primary key of `players` |
| Rebuild Redis for one period | after a Redis loss | `game_id, time_window, period` prefix | primary key of `best_scores` (its prefix) |
| Drop a day of history | daily | a whole partition | none: partitioning |

```mermaid
erDiagram
    players ||--o{ score_events : "user_id"
    players ||--o{ best_scores : "user_id"
    players {
        bigint user_id PK
        text username
        text avatar_url
        timestamptz created_at
    }
    score_events {
        text game_id PK
        text match_id PK
        timestamptz played_at PK "partition key: one partition per day"
        bigint user_id "index (game_id, user_id, played_at DESC)"
        bigint score
    }
    best_scores {
        text game_id PK
        text time_window PK
        text period PK
        bigint user_id PK
        bigint composite "the Redis ZSET score"
    }
```

Design decisions worth defending:

- **Column order of the history index.** Equality columns first (`game_id`, `user_id`), then the
  sort column (`played_at DESC`). The index then returns one player's rows already newest first,
  so `ORDER BY ... LIMIT 20` reads 20 index entries and stops; no sort node in the plan.
- **No foreign keys** from the event tables to `players`: a foreign key is checked on every one of
  the 60K inserts per second, and profiles live in another service in SIS #1. The relation is
  shown in the diagram, not enforced.
- **No extra index on `best_scores`.** An index on `(…, composite DESC)` would allow "top 100 from
  PostgreSQL", but nobody reads the top from here (Redis does) and every upsert would pay for it.
  The price of a write index is measured in step 1: inserts went from p50 2.15 / p99 4.8 ms to 3.20 / 14.4 ms and from 6 613 to 3 712 per second.
- **One statement per write.** `RECORD_SQL` inserts the event and upserts the three best results in
  one statement (a data-modifying CTE): one round trip, one transaction, and both parts are
  idempotent (`ON CONFLICT DO NOTHING`, and `DO UPDATE ... WHERE best.composite < EXCLUDED.composite`,
  the SQL twin of `ZADD GT`).

### 2.1 Write path: Redis first, then PostgreSQL

```mermaid
sequenceDiagram
    autonumber
    participant C as Game server
    participant S as Leaderboard service
    participant R as Redis
    participant P as PostgreSQL primary
    C->>S: SubmitScore(match m-1)
    S->>R: Lua write script (match_id check + ZADD GT)
    R-->>S: applied / replayed / conflict
    alt conflict
        S-->>C: ALREADY_EXISTS / 409, nothing written to PostgreSQL
    else applied or replayed
        S->>P: RECORD_SQL (insert event ON CONFLICT DO NOTHING, raise best results)
        P-->>S: committed
        S-->>C: OK, replayed = false / true
    end
```

The match_id check stays in Redis (SIS #2, one atomic Lua script). PostgreSQL is written for
`applied` **and** for `replayed`: if the first attempt reached Redis and then failed before
PostgreSQL, the client's retry is a `replayed` for Redis, and the idempotent PostgreSQL write
completes the copy instead of skipping it. The client gets OK only after both writes.

This is still a *dual write*: a client that gives up after the Redis write leaves PostgreSQL
without that match. SIS #1 solves it with Kafka as the single log both stores consume; that is
SIS #4. Until then, rebuilding Redis from `best_scores` and the client's retries keep the two close.

## 3. Query plans: before and after

Plans of every variant are in [results/sis3-plans/](results/sis3-plans/) (`EXPLAIN (ANALYZE,
BUFFERS)` on the full data set: 1M players, 6.1M matches over 61 days).

**History, without and with the index** (`1-history-*.txt`):

```
Parallel Seq Scan on score_events            Index Scan using score_events_player_history_idx
  Workers Launched: 2                          Index Cond: (game_id = 'bench' AND user_id = 311366
  Rows Removed by Filter: 2 043 715 × 3          AND played_at >= … AND played_at < …)
  Buffers: shared read=64 980  (≈ 510 MB)      Buffers: shared hit=2 read=5
  JIT: Total 225 ms                            Execution Time: 0.592 ms
Execution Time: 2 807 ms
```

Without the index PostgreSQL reads the whole table (65K pages) to find a player's 3–4 rows,
even with two parallel workers, and compiles the filter with JIT because the plan looks expensive.
With the index it descends one B-tree and reads 7 pages; the rows come out already sorted, so
there is no Sort node and `LIMIT` stops early.

**Names: N+1 against `= ANY`** (`2-*.txt`): each of the 100 single lookups is an index scan of
4 pages taking under a millisecond inside PostgreSQL. The N+1 version is slow because of the
100 round trips and executions (≈ 0.8 ms each through Docker), not because of the plan. `user_id = ANY($1)` is one `Index Scan using players_pkey` returning 100 rows: one round
trip, one plan.

**One day: flat table against partitions** (`4-day-report-*.txt`): the flat table has no index on
`played_at`, so the planner scans all 6.1M rows (65K pages, 2.8 s). On the partitioned table the
planner prunes every other partition at planning time and scans one day: 1 030 pages, 203 ms
(cold cache). An index on `played_at` would also fix the flat table, but it costs every insert
and does nothing for retention.

**History: one bound against two** (`4-history-*.txt`): 38 index scans (31 days of the window +
the 7 future days created ahead) against 31; 33 ms against 8.7 ms on a cold cache.

## 4. Partitioning

`score_events` is `PARTITION BY RANGE (played_at)`, one partition per UTC day:

```mermaid
flowchart LR
    Q["history query<br/>played_at in [now − 30 d, now + 5 min)"] --> PR{"partition pruning"}
    PR -- "skipped" --> OLD["31 days and older"]
    PR -- "scanned" --> W["the last 31 days<br/>each with its own history index"]
    PR -- "skipped" --> FUT["7 days created ahead"]
    RET["retention job"] -- "DROP TABLE score_events_YYYYMMDD" --> OLD
```

- **Why by time.** Rows are written for "now" and removed by age; queries name a time range. A
  range partition per day matches all three. Partitioning by `user_id` (hash) would spread a
  player's history over all partitions and would not help retention at all.
- **The primary key contains `played_at`.** A unique constraint of a partitioned table must contain
  the partition key, because each partition enforces it only for its own rows. `played_at` belongs
  to the match, so `(game_id, match_id, played_at)` is still one row per match; the match_id check
  itself is done in Redis.
- **Partitions are created ahead.** [`ensure_score_partitions`](db/schema.sql) creates the days
  from 7 days back (the oldest result the service accepts) to 7 days ahead; every instance calls it
  at start-up, under an advisory lock so that two instances do not race. In production a daily
  job (pg_cron / a Kubernetes CronJob in SIS #4) calls it.
- **Retention** is [`drop_score_partitions_before`](db/schema.sql): dropping a partition removes a
  day as a metadata change. `DELETE` of the same day rewrites every row into the WAL, which the
  replica must replay, and leaves dead tuples for VACUUM: 2.76 s and 13.6 MB of WAL for `DELETE`, against 64 ms and 0.21 MB for `DROP`.
- **Both bounds in the query.** The first history query had only `played_at >= now − 30 days`.
  The planner then had to keep the 7 empty partitions created ahead, and the ordered `Append`
  probed them on every call. Adding `played_at < now + 5 min` (no accepted match is later, see
  SIS #2 validation) prunes them: p50 5.70 → 4.56 ms and 840 → 1 058 requests/s.
- **What partitioning costs.** For the per-player history the flat table with the same index is
  still faster: p50 2.11 ms and 4 845 requests/s on the flat table against 4.56 ms and 1 058 requests/s on the partitions. One B-tree descent finds the player's rows
  in a flat index, while the partitioned table descends one small index per day of the window
  (31 descents; a player with ≥ 20 matches in the last days stops earlier). Partitioning is chosen
  for what it gives elsewhere: the one-day query (×18 at p50) and retention.

## 5. Connection pooling

Opening a PostgreSQL connection means a TCP handshake, SCRAM authentication and the server forking
a new backend process (several MB of memory each). Two levels of pooling remove that from the
request path:

```mermaid
flowchart LR
    subgraph S1["service process 1"]
        A1["asyncpg pool<br/>up to 20"]
    end
    subgraph S2["service process N"]
        A2["asyncpg pool<br/>up to 20"]
    end
    A1 --> PB["PgBouncer<br/>pool_mode = transaction<br/>max_client_conn 2000"]
    A2 --> PB
    PB -- "20 server connections" --> P[("primary<br/>max_connections 200")]
```

- **asyncpg pool** ([`wiring.py`](src/leaderboard/wiring.py)): long-lived connections inside a
  process; `command_timeout = 80 ms` (same budget reasoning as the Redis timeout in SIS #2).
- **PgBouncer in transaction mode** ([`deploy/pgbouncer/pgbouncer.ini`](deploy/pgbouncer/pgbouncer.ini)):
  a server connection is lent for one transaction. Every query of the service is one transaction,
  so 30 instances × 20 client connections (SIS #1 sizing) share 20 server backends per database.
  20 is about the primary's cores × 4 to cover I/O waits; more backends than cores only add
  context switching and lock contention.
- **A warm pool.** Found with `pg_stat_statements` in a benchmark run: asyncpg's catalog query
  `typeinfo_tree` ran 64 times at **6.9 s on average**. asyncpg runs it once per connection, the
  first time a statement uses an array type (the names query `= ANY($1::bigint[])`, the record
  statement's `unnest` arrays). A pool that opens connections lazily (`min_size = 1`) runs it
  inside the first requests of a burst, on a busy server. The service now opens the whole pool at
  start-up and prepares its statements on every new connection (`init` in `wiring.py`), so the
  lookup happens before the first request.
- **Prepared statements.** asyncpg prepares every statement. In transaction mode the next
  transaction may run on another backend, so PgBouncer ≥ 1.21 tracks protocol-level prepared
  statements (`max_prepared_statements = 200`) and re-prepares them where needed. Older guides
  disable asyncpg's statement cache instead (`statement_cache_size=0`), which costs a parse and plan
  on every query.
- **What it gives** (step 3): 

  | History query, 16 clients | p50, ms | p99, ms | req/s |
  |---|---|---|---|
  | new connection per request, directly to PostgreSQL | 201.6 | 522.7 | 72.5 |
  | new connection per request, through PgBouncer | 63.1 | 99.0 | 249.0 |
  | pool, directly | 3.90 | 77.5 | 1 345 |
  | pool, through PgBouncer | 4.49 | 74.7 | 1 264 |

  A new direct connection costs ~200 ms here: SCRAM authentication plus forking a backend on a
  CPU-limited container. Through PgBouncer the backend already exists, only the client side of the
  handshake remains. With an application pool both disappear; PgBouncer then adds no measurable
  latency (the difference is within the p99 range of the repeats). Its value shows with many
  clients: 250 clients connecting at once directly got `sorry, too many clients already` for 948
  of 1 500 requests (the primary hit `max_connections = 200`); through PgBouncer none failed and
  the primary saw 36 connections.

## 6. Read replica

The replica is a hot standby cloned with `pg_basebackup --write-recovery-conf`
([`deploy/postgres/replica-entrypoint.sh`](deploy/postgres/replica-entrypoint.sh)) that streams the
primary's WAL asynchronously. The service sends names and history to it (`DATABASE_REPLICA_URL`)
and every write to the primary.

Step 5 runs the service's mix (writes = `RECORD_SQL`; reads = history and names, half each)
with the reads on the primary and then on the replica:

| Mixed load | Variant | writes p50 / p99, ms | writes/s | reads p50 / p99, ms | reads/s | replication lag, median / max |
|---|---|---|---|---|---|---|
| saturation (16 writers, 32 readers) | reads on the primary | 25.1 / 119.4 | 324 | 29.3 / 117.7 | 683 | 8 ms / 230 ms |
| | reads on the replica | 8.2 / 47.1 | **1 357** | 23.3 / 176.4 | 697 | 674 ms / 1.14 s |
| fixed rate, 40 writes/s + 80 reads/s | reads on the primary | 4.49 / 158.3 | 40 | 5.41 / 31.7 | 80 | 1 ms / 281 ms |
| | reads on the replica | 4.25 / **13.8** | 40 | 5.38 / 19.3 | 80 | 1 ms / 8 ms |

- **At a fixed rate** the medians do not change (the primary is not saturated), but the tail does:
  writes no longer queue behind reads for the primary's two CPUs, so write p99 falls from 158 to
  14 ms and read p99 from 32 to 19 ms.
- **At saturation** the primary freed of reads accepts **4.2×** more writes with 2.5× lower p99.
  The reads keep their rate, now on the replica, but their p99 rises (118 → 176 ms): the replica's
  two CPUs replay 4× more WAL while serving them, and replay falls behind to 0.7–1.1 s. That is
  still inside the 2 s freshness of SIS #1, but it is the replica's limit: more read load needs
  more replicas.

**Trade-offs of an asynchronous replica:**

- **Stale reads.** A match just written may be missing from the history read on the replica for the
  replication lag. SIS #1 allows 2 s of staleness for the leaderboard; the history uses the same
  rule. A screen that must show the player's own write at once would read that one query from the
  primary (read-your-writes), not move all reads back.
- **Lag grows when the replica is overloaded.** WAL is replayed by one process; when the replica's
  CPUs are busy with reads, replay falls behind (step 5 at saturation). Read capacity therefore
  comes from several replicas, and replay lag (`pg_stat_replication.replay_lag`) is an alert.
- **Recovery conflicts.** When replay must remove row versions that a running query on the replica
  may still need (cleanup of an update), it waits `max_standby_streaming_delay` (30 s) and then
  cancels that query: `canceling statement due to conflict with recovery`. It happened to 9 reads
  in an earlier saturated run, when the replica, with a cold cache, was 15–45 s behind. `hot_standby_feedback = on` prevents it
  at the cost of bloat on the primary; here the reads are short and retried, so the default stays.
- **Failover is manual here.** Promoting the replica (`pg_ctl promote`) and moving PgBouncer is the
  operator's job; automating it (Patroni) belongs to SIS #4.

## 7. Benchmark: method and every result

[`bench/run_db_benchmark.py`](bench/run_db_benchmark.py) seeds 1M players and 100K matches a day
for 61 days (6.1M rows, the same rows in a flat copy `baseline.score_events`), then runs five
steps. Each step changes one thing and measures the same queries before and after:

```mermaid
flowchart LR
    S["seed: 1M players,<br/>6.1M matches"] --> I["1. index"] --> B["2. N+1 → ANY"] --> C["3. pooling"] --> PT["4. partitions"] --> RP["5. replica"]
```

- Closed loop with 16 concurrent clients (the service's pool size), warm-up first; slow variants
  (full scans) get fewer requests. Every variant runs **3 times**; tables show the medians and the
  range of p99 over the three runs.
- Before every step: `CHECKPOINT` and a wait until the replica has replayed all WAL, so that the
  previous step's background work (an index build writes 200 MB of WAL) does not land in the
  next step.
- Step 5 runs the mixed load twice: at saturation, and open loop at a fixed rate, timing each
  request from its scheduled start (coordinated omission, as in SIS #2).
- Set-up: Apple M2 (8 cores), Docker Desktop VM with 8 CPUs and 4 GB;
  PostgreSQL 17.12, primary and replica limited to **2 CPUs each** (`cpus: 2`), `shared_buffers`
  256 MB; PgBouncer 1.24.0; asyncpg 0.32.0, Python 3.14.6. Other applications were running
  (load average ≈ 5), so absolute numbers are noisy; every comparison is between variants run
  back to back in the same conditions.

### 7.1 Every gain, explained

| Step | Variant | p50, ms | p95, ms | p99, ms | req/s | Why |
|---|---|---|---|---|---|---|
| 1. Index | history, primary key only | 12 900 | 18 206 | 18 610 | 1.3 | every request scans 6.1M rows (65K pages); 16 such scans share 2 CPUs |
| | history, + index | 2.87 | 13.2 | 30.1 | 3 566 | a B-tree descent and 7 pages; rows come sorted, LIMIT stops early |
| | insert, primary key only | 2.15 | 3.6 | 4.8 | 6 613 | one table, one index to update |
| | insert, + index | 3.20 | 10.1 | 14.4 | 3 712 | the price: a second B-tree updated on every insert, more WAL |
| 2. N+1 | names, 100 queries | 80.5 | 125.2 | 164.3 | 193 | 100 round trips and executions per page |
| | names, one `= ANY` query | 2.86 | 14.7 | 51.5 | 2 828 | one round trip, one index scan for 100 keys |
| 3. Connections | new connection per request, direct | 201.6 | 373.5 | 522.7 | 72.5 | TCP + SCRAM + a forked backend per request |
| | new connection per request, PgBouncer | 63.1 | 78.5 | 99.0 | 249 | backend reused, client handshake remains |
| | pool, direct | 3.90 | 69.3 | 77.5 | 1 345 | no connection work in the request |
| | pool, PgBouncer | 4.49 | 68.3 | 74.7 | 1 264 | same, plus multiplexing of many clients |
| | 250 clients connect, direct | 4 050 | 5 418 | 5 463 | 32.8 | 948 / 1 500 refused at `max_connections` |
| | 250 clients connect, PgBouncer | 935 | 1 688 | 1 780 | 237 | 0 refused, queued in PgBouncer, 36 server connections |
| 4. Partitioning | one day, flat table | 10 647 | 15 645 | 17 518 | 1.4 | scans 61 days to keep one |
| | one day, partitions | 599 | 1 018 | 1 310 | 25.0 | pruning: one 100K-row partition |
| | history, flat + index | 2.11 | 6.3 | 17.7 | 4 845 | one index descent |
| | history, partitions, lower bound only | 5.70 | 78.3 | 90.5 | 840 | 38 index descents, 7 of them into empty future days |
| | history, partitions, both bounds | 4.56 | 75.1 | 84.7 | 1 058 | 31 descents: the future days are pruned |
| | insert, flat + index | 3.60 | 13.9 | 27.1 | 3 042 | indexes of 6.1M rows: deep, mostly out of cache |
| | insert, partitions + index | 2.23 | 6.0 | 8.3 | 5 583 | today's partition and its small indexes stay in cache |

**Why p95/p99 of the fast queries sit at 70–80 ms.** The PostgreSQL containers are limited to
2 CPUs with a CFS quota (200 ms of CPU per 100 ms period). When 16 clients use it up early in a
period, the whole container is paused until the next one. The cgroup counters confirm it: the
primary was throttled in 18 944 of 40 387 periods. A request that lands in such a pause waits up
to the rest of the 100 ms period, which is what p95/p99 show; p50 is unaffected. This is the
"CPU throttling and p99" effect of the course's Kubernetes week, reproduced on purpose by
`cpus: 2`, and an argument for CPU limits above the steady-state use (SIS #4).

**`pg_stat_statements`** after the run (top of [results/sis3-db.md](results/sis3-db.md)) ranks
the statements by total time: the two flat-table queries of the "before" variants take 4 100 of
the 5 000 seconds of server time of the top eight (83 %). That is how a slow query is found in
production, before its plan is read.

## 8. Timeouts and failures

PostgreSQL follows the SIS #2 budget: every query has `command_timeout = 80 ms` (asyncpg cancels
it on the server), inside the 100 ms server budget. A PostgreSQL failure (`asyncpg.PostgresError`,
a closed connection, a refused connection) is reported like a Redis failure: `UNAVAILABLE` / `503`,
which clients retry ([`wiring.py`](src/leaderboard/wiring.py), `STORAGE_ERRORS`). A retried write
is safe in both stores (section 2.1).

**Cold start.** Right after a restart the very first history request can still miss the budget
once (`504`, retried by the client); the next ones take 2–10 ms. The likely cause is that a fresh
server backend first has to load the catalog entries of the 31 partitions of the window and their
indexes. In Kubernetes (SIS #4) a readiness
probe that runs the queries once keeps traffic away until then.

## 9. Capacity against SIS #1

SIS #1 expects at peak **60K match results/s** and **120K reads/s**, half of them Top-100 pages.

- **Writes.** One `RECORD_SQL` per match (an insert and three upserts, one commit) reached
  1 357/s on a primary limited to 2 CPUs (step 5, reads on the replica), ≈ 680/s per core. Even
  perfect scaling to a 64-core primary gives ~43K/s, below the peak. One transaction per match is
  therefore the limit, not the number of servers: the Kafka consumer of SIS #4 writes a batch of
  hundreds of matches per statement (one round trip and one WAL flush per batch). Batching comes
  before sharding, as the instructor requires.
- **History size.** A day of 100K matches takes 23 MB (8 MB table, 15 MB indexes), ≈ 230 B per
  match. 500M matches a day is ≈ 115 GB a day, ≈ 3.6 TB for the 31-day window on the primary and
  on every replica: large NVMe disks, not sharding. Days are dropped after the window; keeping a
  year (as SIS #1 planned for Cassandra) would mean detaching old partitions to cheap storage.
- **Reads.** One server with 2 CPUs served ~2 800 Top-100 name lookups/s (step 2) or ~1 000
  history pages/s (step 4); a replica of the same size serves about as much. 60K Top-100 pages/s would need dozens of such replicas, which is why
  SIS #1 caches the Top-100 with names for a few seconds: the cache (SIS #4) turns 60K reads/s
  into a handful of queries.

## 10. Code changes in SIS #3

```
db/schema.sql                      tables, indexes, partition functions (idempotent)
deploy/postgres/                   primary init (replication role), replica entrypoint
deploy/pgbouncer/                  PgBouncer image and config
docker-compose.yml                 + postgres-primary, postgres-replica, pgbouncer, migrate
src/leaderboard/
  history.py                       PostgresMatchHistory: record (one statement), recent matches
  players.py                       PostgresPlayerDirectory: names of many players in one query
  service.py                       writes PostgreSQL after Redis; names; history; 7-day limit
  wiring.py                        asyncpg pools (primary, replica), partitions at start-up,
                                   STORAGE_ERRORS for both stores
  transport/, clients/             GetMatchHistory / GET .../players/{id}/matches, username
proto/leaderboard/v1/              username = 4 (a new number, compatible), GetMatchHistory
tests/test_postgres.py             the SQL against a real PostgreSQL (make test-pg)
bench/run_db_benchmark.py          the five steps above
```

The service still depends on interfaces, not on PostgreSQL: `MatchHistory` and `PlayerDirectory`
are protocols in [`service.py`](src/leaderboard/service.py), so the unit and contract tests use
in-memory versions (the same idea as `fakeredis` in SIS #2), and `tests/test_postgres.py` checks the
real SQL, including that the history query reads only the partitions of its window.

## 11. Running

```bash
make install            # virtualenv + dependencies (Python 3.12+)
make up                 # Redis, PostgreSQL primary + replica, PgBouncer, schema, both servers
make test               # 59 unit and contract tests; the 4 PostgreSQL tests skip without a DB
make test-pg            # the SQL against the PostgreSQL of `make up` / `make db-up`
make lint
```

Benchmark (only the PostgreSQL part runs in Docker; `brew install postgresql` for `psql`):

```bash
make db-up              # primary, replica, PgBouncer, schema
make bench-db           # seeds once (~5 min), then the five steps; results/sis3-db.md
```

Try the new endpoint (after `make up`):

```bash
curl -s "localhost:8000/v1/games/demo/players/42/matches?limit=5"
```

Ports: primary `5442`, replica `5443`, PgBouncer `6442` (databases `leaderboard` and
`leaderboard_replica`), Redis `6380`, gRPC `50051`, REST `8000`. Credentials are development
defaults (`leaderboard` / `leaderboard`) and are not meant for anything else.

## 12. Limitations and next steps (SIS #4)

- Writes are one transaction per match. At the SIS #1 peak they have to be batched: the Kafka
  consumer of SIS #4 inserts hundreds of matches per statement, which also removes the dual write.
- One replica, asynchronous, manual failover; Patroni and more replicas in SIS #4.
- Names are read on every `GetTop`; the SIS #1 cache of the Top-100 with names belongs to SIS #4.
- Partition maintenance runs at start-up; a scheduled job is needed in production.
- The measurements share a laptop with other applications (section 7); the ratios between
  variants are what the report relies on, not the absolute numbers.

