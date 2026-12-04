# Game Leaderboard — SIS #3: Database tuning

> SIS #3 report (database tuning), moved here from the README when SIS #4 began. Paths are relative to this folder; the code has moved on since (writes now go through Kafka, see the [README](../README.md)), the measurements are those of SIS #3.


The leaderboard of SIS #1 and SIS #2 kept everything in Redis. SIS #3 adds **PostgreSQL** as the
system of record, designs its schema and indexes for the service's own queries, and tunes it
with **partitioning, a streaming read replica and connection pooling (PgBouncer)**. Every change
is measured before and after on the same queries, with `EXPLAIN ANALYZE` of both.

- Design (SIS #1): [Game Leaderboard — System Design](https://claude.ai/artifact/2uf3mRdtTTXF3ME17yWmmc)
- Protocol (SIS #2): [docs/sis2-protocol.md](sis2-protocol.md): gRPC vs REST, idempotency,
  timeouts, retries
- Measurements: [results/sis3-db.md](../results/sis3-db.md), plans in [results/sis3-plans/](../results/sis3-plans/)

## Results at a glance

Medians of 3 runs each, 16 concurrent clients, 1M players and 6.1M matches
([full table](../results/sis3-db.md), method in section 7).

| Change | Measured on | Before | After | Gain |
|---|---|---|---|---|
| Index `(game_id, user_id, played_at DESC)` | a player's last 20 matches | p50 12.3 s, p99 19.7 s (full scan) | p50 2.66 ms, p99 41.1 ms | ×4 600 p50, ×480 p99 |
| One `= ANY($1)` query instead of N+1 | names of a Top-100 page | p50 70.4 ms, p99 152 ms | p50 2.74 ms, p99 41.6 ms | ×26 p50, ×3.7 p99 |
| Connection pool (asyncpg) + PgBouncer | history query | new connection per request: p50 217 ms, p99 479 ms | pool via PgBouncer: p50 4.96 ms, p99 79.0 ms | ×44 p50, ×6 p99 |
| PgBouncer | 250 clients connecting at once | 845 of 1 500 refused (`too many clients`) | 0 refused, 36 server connections | no errors |
| Daily partitions | best players of one day | p50 11.1 s, p99 16.9 s | p50 691 ms, p99 1.34 s | ×16 p50, ×13 p99 |
| Daily partitions | removing one day, 100 000 rows (retention) | `DELETE`: 525 ms, 13.5 MB WAL | `DROP`: 95 ms, 0.07 MB WAL | ×5.5 time, ×190 less WAL |
| Read replica | 40 writes/s + 80 reads/s | write p99 126 ms (17–352 over 3 runs) | write p99 15.0 ms (12–130) | ×8 p99, 2 of 3 runs |
| Read replica | the same mix at saturation, 10 s | 242 writes/s, replica 9 ms behind | 2 507 writes/s, replica 9.5 s behind | ×10 writes, but too stale |

What the tuning **costs** is measured too: the history index slows inserts (p99 6.0 → 10.9 ms,
−23 % throughput), the partitioned history query is slower than a flat table with the same
index (p50 4.57 vs 2.21 ms), and a saturated replica falls seconds behind. All are explained below.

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

[`db/schema.sql`](../db/schema.sql) is the whole schema. Every index exists for a query of the
service, and nothing else is indexed:

| Query (code) | How often | Access path | Index |
|---|---|---|---|
| Record a match: insert the event, raise three best results ([`history.py`](../src/leaderboard/history.py), `RECORD_SQL`) | every write, 60K/s peak in SIS #1 | insert + 3 upserts by key | the primary keys, nothing more |
| A player's last 20 matches of 30 days (`RECENT_SQL`) | profile screen | `game_id = ? AND user_id = ? AND played_at` in a range, newest first, `LIMIT 20` | `(game_id, user_id, played_at DESC)` on `score_events` |
| Names of a Top-100 page ([`players.py`](../src/leaderboard/players.py), `USERNAMES_SQL`) | every `GetTop` / `GetPlayerStanding` | 100 keys at once: `user_id = ANY($1)` | primary key of `players` |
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
  The price of a write index is measured in step 1: inserts went from p50 2.09 / p99 5.97 ms to 2.82 / 10.85 ms and from 5 441 to 4 205 per second.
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

Plans of every variant are in [results/sis3-plans/](../results/sis3-plans/) (`EXPLAIN (ANALYZE,
BUFFERS)` on the full data set: 1M players, 6.1M matches over 61 days).

**History, without and with the index** (`1-history-*.txt`):

```
Sort (Sort Key: played_at DESC)               Index Scan using score_events_player_history_idx
  Parallel Seq Scan on score_events            Index Cond: (game_id = 'bench' AND user_id = 311366
  Workers Launched: 2                            AND played_at >= … AND played_at < …)
  Rows Removed by Filter: 2 039 432 × 3        Buffers: shared hit=1 read=5
  Buffers: shared read=63 840  (≈ 500 MB)      Execution Time: 0.580 ms
  JIT: Total 228 ms
Execution Time: 1 131 ms
```

Without the index PostgreSQL reads the whole table (64K pages) to find a player's 2–4 rows,
even with two parallel workers, sorts them, and compiles the filter with JIT because the plan
looks expensive. With the index it descends one B-tree and reads 6 pages; the rows come out already sorted, so
there is no Sort node and `LIMIT` stops early.

**Names: N+1 against `= ANY`** (`2-*.txt`): each of the 100 single lookups is an index scan of
4 pages taking under a millisecond inside PostgreSQL. The N+1 version is slow because of the
100 round trips and executions (≈ 0.8 ms each through Docker), not because of the plan. `user_id = ANY($1)` is one `Index Scan using players_pkey` returning 100 rows: one round
trip, one plan.

**One day: flat table against partitions** (`4-day-report-*.txt`): the flat table has no index on
`played_at`, so the planner scans all 6.1M rows (64K pages, 3.4 s). On the partitioned table the
planner prunes every other partition at planning time and scans one day: 1 030 pages, 139 ms
(cold cache). An index on `played_at` would also fix the flat table, but it costs every insert
and does nothing for retention.

**History: one bound against two** (`4-history-*.txt`): 38 index scans (31 days of the window +
the 7 future days created ahead) against 31; 45 ms against 11 ms on a cold cache.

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
  range partition per day matches all three. `HASH (user_id)` would keep all rows of one player in
  one partition, which suits the per-player history, but every partition would then hold every
  day: an old day could not be dropped (only `DELETE`d from all partitions), and a one-day report
  would read all of them. Range by day gives both: retention is one `DROP`, and a daily report
  reads one partition.
- **The primary key contains `played_at`.** A unique constraint of a partitioned table must contain
  the partition key, because each partition enforces it only for its own rows. `played_at` belongs
  to the match, so `(game_id, match_id, played_at)` is still one row per match; the match_id check
  itself is done in Redis.
- **Partitions are created ahead.** [`ensure_score_partitions`](../db/schema.sql) creates the days
  from 7 days back (the oldest result the service accepts) to 7 days ahead, under an advisory lock
  so that two instances do not race. Every instance calls it at start-up and then every hour
  ([`partitions.py`](../src/leaderboard/partitions.py)): a service that ran for more than a week
  without a restart would otherwise reach the last partition, and from then on every match would
  be accepted by Redis and fail in PostgreSQL. A failed attempt is logged and retried an hour
  later; the week ahead is the headroom. `tests/test_postgres.py` checks that a match after the
  last prepared day fails with `no partition` and is stored once the maintenance has run.
- **Retention** is [`drop_score_partitions_before`](../db/schema.sql): dropping a partition removes a
  day as a metadata change. `DELETE` of the same day rewrites every row into the WAL, which the
  replica must replay, and leaves dead tuples for VACUUM. For the same 100 000 rows (the
  benchmark checks that both tables hold the same rows of that day): 525 ms and 13.5 MB of WAL for
  `DELETE`, against 95 ms and 0.07 MB for `DROP`. The flat table has no index on `played_at`, so the
  `DELETE` also scans all 6.1M rows to find the day.
- **Both bounds in the query.** The first history query had only `played_at >= now − 30 days`.
  The planner then had to keep the 7 empty partitions created ahead, and the ordered `Append`
  probed them on every call. Adding `played_at < now + 5 min` (no accepted match is later, see
  SIS #2 validation) prunes them: p50 5.70 → 4.57 ms and 844 → 1 165 requests/s.
- **What partitioning costs.** For the per-player history the flat table with the same index is
  still faster: p50 2.21 ms and 5 051 requests/s on the flat table against 4.57 ms and
  1 165 requests/s on the partitions. One B-tree descent finds the player's rows
  in a flat index, while the partitioned table descends one small index per day of the window
  (31 descents; a player with ≥ 20 matches in the last days stops earlier). Partitioning is chosen
  for what it gives elsewhere: the one-day query (×16 at p50) and retention.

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

- **asyncpg pool** ([`wiring.py`](../src/leaderboard/wiring.py)): long-lived connections inside a
  process; `command_timeout = 80 ms` (same budget reasoning as the Redis timeout in SIS #2).
- **PgBouncer in transaction mode** ([`deploy/pgbouncer/pgbouncer.ini`](../deploy/pgbouncer/pgbouncer.ini)):
  a server connection is lent for one transaction. Every query of the service is one transaction,
  so 30 instances × 20 client connections (SIS #1 sizing) share 20 server backends per database.
  20 is about the primary's cores × 4 to cover I/O waits; more backends than cores only add
  context switching and lock contention.
- **A warm pool.** Found with `pg_stat_statements` in a benchmark run: asyncpg's catalog query
  `typeinfo_tree` ran 64 times at **4–7 s on average** (4.2 s in the final run). asyncpg runs it once per connection, the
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
  | new connection per request, directly to PostgreSQL | 216.8 | 478.8 | 64.8 |
  | new connection per request, through PgBouncer | 120.7 | 440.2 | 120.2 |
  | pool, directly | 6.60 | 87.1 | 770 |
  | pool, through PgBouncer | 4.96 | 79.0 | 1 109 |

  A new direct connection costs ~200 ms here: SCRAM authentication plus forking a backend on a
  CPU-limited container. Through PgBouncer the backend already exists, only the client side of the
  handshake remains. With an application pool both disappear; PgBouncer then adds no measurable
  latency (here it was even slightly faster, within the noise of the run). Its value shows with
  many clients: 250 clients connecting at once directly got `sorry, too many clients already` for
  845 of 1 500 requests (the primary hit `max_connections = 200`); through PgBouncer none failed and
  the primary saw 36 connections.

## 6. Read replica

The replica is a hot standby cloned with `pg_basebackup --write-recovery-conf`
([`deploy/postgres/replica-entrypoint.sh`](../deploy/postgres/replica-entrypoint.sh)) that streams the
primary's WAL asynchronously. The service sends names and history to it (`DATABASE_REPLICA_URL`)
and every write to the primary.

Step 5 runs the service's mix (writes = `RECORD_SQL`; reads = history and names, half each)
with the reads on the primary and then on the replica. Writers and readers start together and
stop together after the same interval, and each variant starts only once the replica has caught
up with the previous one. p99 is the median of 3 runs; the range shows the lowest and highest:

| Mixed load | Variant | writes p50 / p99 (range), ms | writes/s | reads p50 / p99 (range), ms | reads/s | replication lag, median / max |
|---|---|---|---|---|---|---|
| saturation for 10 s (16 writers, 32 readers) | reads on the primary | 72.6 / 169 (117–207) | 242 | 24.1 / 110 (104–202) | 660 | 9 ms / 105 ms |
| | reads on the replica | 3.4 / 41.6 (36–43) | **2 507** | 68.7 / 233 (215–250) | 503 | **9.5 s / 22 s** |
| fixed rate for 20 s, 40 writes/s + 80 reads/s | reads on the primary | 4.44 / 126 (18–352) | 40 | 5.23 / 60.6 (20–334) | 80 | 1 ms / 189 ms |
| | reads on the replica | 4.85 / **15.0** (12–130) | 40 | 5.37 / 15.4 (14–25) | 80 | 1 ms / 1.2 s |

- **At a fixed rate** the medians do not change (the primary is not saturated), but the tail
  does: writes no longer queue behind reads for the primary's two CPUs. Write p99 was 15 ms or
  less in 2 of 3 runs with the replica and 126 ms or more in 2 of 3 without it; one run of each
  overlaps (130 ms with the replica, 18 ms without), so three runs show a lower and steadier tail,
  not a fixed factor. Read p99 stayed within 14–25 ms on the replica against 20–334 ms on the
  primary. The 1.2 s maximum of the lag is most likely a stale value: `pg_stat_replication` keeps
  showing the last measured lag for a short time after the replica has caught up (here, with the
  saturated run before it), while the median stays at 1 ms.
- **At saturation** the primary freed of reads accepts **10×** more writes (242 → 2 507/s) with
  4× lower p99. That is not a free gain: the reads on the replica fall from 660 to 503/s, and the
  replica, replaying 10× more WAL on its two CPUs while serving them, falls **9.5 s behind on
  median and 22 s at worst**, far beyond the 2 s freshness of SIS #1. One replica of the
  primary's size therefore cannot absorb a sustained write rate the primary itself can take: the
  fixed-rate run is the realistic operating point, and more write or read load needs batched
  writes (section 9) and more or larger replicas, with replay lag as an alert.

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
  in an earlier saturated run, when the replica, with a cold cache, was 15–45 s behind (none in
  the final run). `hot_standby_feedback = on` prevents it
  at the cost of bloat on the primary; here the reads are short and retried, so the default stays.
- **Failover is manual here.** Promoting the replica (`pg_ctl promote`) and moving PgBouncer is the
  operator's job; automating it (Patroni) belongs to SIS #4.

## 7. Benchmark: method and every result

[`bench/run_db_benchmark.py`](../bench/run_db_benchmark.py) works in a database of its own,
`leaderboard_bench` on the same primary and replica (created on first use with `db/schema.sql`,
reached through PgBouncer as `leaderboard_bench` and `leaderboard_bench_replica`): its retention
step drops whole partitions, which must never hold the service's matches. It seeds 1M players and
100K matches a day for 61 days (6.1M rows, the same rows in a flat copy `baseline.score_events`),
creates the 7 empty partitions ahead that the service creates at start-up (and checks that all 7
exist), then runs five steps. Each step changes one thing and measures the same queries before
and after:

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
- Step 5 runs the mixed load twice: at saturation (16 writers and 32 readers in a closed loop),
  and open loop at a fixed rate, timing each request from its scheduled start (coordinated
  omission, as in SIS #2). In both, writers and readers start together and stop together after
  the same interval (10 s at saturation, 20 s at the fixed rate), so both rates describe the same
  sustained mixed load, not a short burst of writes next to a longer run of reads.
- Retention removes the oldest day from both tables; before measuring, the benchmark checks that
  both hold the same number of rows for it and that the partition holds no other game's matches.
- Set-up: Apple M2 (8 cores), Docker Desktop VM with 8 CPUs and 4 GB;
  PostgreSQL 17.12, primary and replica limited to **2 CPUs each** (`cpus: 2`), `shared_buffers`
  256 MB; PgBouncer 1.24.0; asyncpg 0.32.0, Python 3.14.6. Other applications were running
  (load average ≈ 5), so absolute numbers are noisy; every comparison is between variants run
  back to back in the same conditions.

### 7.1 Every gain, explained

| Step | Variant | p50, ms | p95, ms | p99, ms | req/s | Why |
|---|---|---|---|---|---|---|
| 1. Index | history, primary key only | 12 264 | 17 852 | 19 723 | 1.3 | every request scans 6.1M rows (64K pages); 16 such scans share 2 CPUs |
| | history, + index | 2.66 | 6.92 | 41.1 | 3 791 | a B-tree descent and 6 pages; rows come sorted, LIMIT stops early |
| | insert, primary key only | 2.09 | 3.80 | 5.97 | 5 441 | one table, one index to update |
| | insert, + index | 2.82 | 7.95 | 10.9 | 4 205 | the price: a second B-tree updated on every insert, more WAL |
| 2. N+1 | names, 100 queries | 70.4 | 110.6 | 152.3 | 207 | 100 round trips and executions per page |
| | names, one `= ANY` query | 2.74 | 5.78 | 41.6 | 3 663 | one round trip, one index scan for 100 keys |
| 3. Connections | new connection per request, direct | 216.8 | 388.5 | 478.8 | 64.8 | TCP + SCRAM + a forked backend per request |
| | new connection per request, PgBouncer | 120.7 | 208.6 | 440.2 | 120 | backend reused, client handshake remains |
| | pool, direct | 6.60 | 79.8 | 87.1 | 770 | no connection work in the request |
| | pool, PgBouncer | 4.96 | 71.1 | 79.0 | 1 109 | same, plus multiplexing of many clients |
| | 250 clients connect, direct | 5 037 | 7 353 | 7 446 | 28.7 | 845 / 1 500 refused at `max_connections` |
| | 250 clients connect, PgBouncer | 981 | 1 709 | 1 786 | 220 | 0 refused, queued in PgBouncer, 36 server connections |
| 4. Partitioning | one day, flat table | 11 080 | 15 456 | 16 950 | 1.5 | scans 61 days to keep one |
| | one day, partitions | 691 | 1 280 | 1 339 | 21.5 | pruning: one 100K-row partition |
| | history, flat + index | 2.21 | 4.93 | 29.1 | 5 051 | one index descent |
| | history, partitions, lower bound only | 5.70 | 77.7 | 88.2 | 844 | 38 index descents, 7 of them into empty future days |
| | history, partitions, both bounds | 4.57 | 70.8 | 78.2 | 1 165 | 31 descents: the future days are pruned |
| | insert, flat + index | 3.51 | 6.29 | 10.0 | 4 062 | indexes of 6.1M rows: deep, mostly out of cache |
| | insert, partitions + index | 2.31 | 4.29 | 7.07 | 5 722 | today's partition and its small indexes stay in cache |

**Why p95/p99 of the fast queries sit at 70–80 ms.** The PostgreSQL containers are limited to
2 CPUs with a CFS quota (200 ms of CPU per 100 ms period). When 16 clients use it up early in a
period, the whole container is paused until the next one. The cgroup counters confirm it: since
it started (two full benchmark runs) the primary was throttled in 11 615 of 22 327 periods (52 %). A request that lands in such a pause waits up
to the rest of the 100 ms period, which is what p95/p99 show; p50 is unaffected. This is the
"CPU throttling and p99" effect of the course's Kubernetes week, reproduced on purpose by
`cpus: 2`, and an argument for CPU limits above the steady-state use (SIS #4).

**`pg_stat_statements`** after the run (top of [results/sis3-db.md](../results/sis3-db.md)) ranks
the statements by total time: the two flat-table queries of the "before" variants take 4 000 of
the 5 200 seconds of server time of the top eight (77 %). That is how a slow query is found in
production, before its plan is read.

## 8. Timeouts and failures

PostgreSQL follows the SIS #2 budget: every query has `command_timeout = 80 ms` (asyncpg cancels
it on the server), inside the 100 ms server budget. A PostgreSQL failure (`asyncpg.PostgresError`,
a closed connection, a refused connection) is reported like a Redis failure: `UNAVAILABLE` / `503`,
which clients retry ([`wiring.py`](../src/leaderboard/wiring.py), `STORAGE_ERRORS`). A retried write
is safe in both stores (section 2.1).

**Cold start.** Right after a restart the very first history request can still miss the budget
once (`504`, retried by the client); the next ones take 2–10 ms. The likely cause is that a fresh
server backend first has to load the catalog entries of the 31 partitions of the window and their
indexes. In Kubernetes (SIS #4) a readiness
probe that runs the queries once keeps traffic away until then.

## 9. Capacity against SIS #1

SIS #1 expects at peak **60K match results/s** and **120K reads/s**, half of them Top-100 pages.

- **Writes.** One `RECORD_SQL` per match (an insert and three upserts, one commit) reached
  2 507/s on a primary limited to 2 CPUs (step 5, reads on the replica), ≈ 1 250/s per core. Even
  perfect scaling to a 64-core primary gives ~80K/s, barely above the peak, and step 5 shows that a
  replica cannot replay even 2 500 writes/s while serving reads. One transaction per match is
  therefore the limit, not the number of servers: the Kafka consumer of SIS #4 writes a batch of
  hundreds of matches per statement (one round trip and one WAL flush per batch). Batching comes
  before sharding, as the instructor requires.
- **History size.** A day of 100K matches takes 23 MB (8 MB table, 15 MB indexes), ≈ 230 B per
  match. 500M matches a day is ≈ 115 GB a day, ≈ 3.6 TB for the 31-day window on the primary and
  on every replica: large NVMe disks, not sharding. Days are dropped after the window; keeping a
  year (as SIS #1 planned for Cassandra) would mean detaching old partitions to cheap storage.
- **Reads.** One server with 2 CPUs served ~3 700 Top-100 name lookups/s (step 2) or ~1 200
  history pages/s (step 4); a replica of the same size serves about as much. 60K Top-100 pages/s
  would need dozens of such replicas, which is why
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
  partitions.py                    PartitionMaintainer: partitions ahead at start-up, then hourly
  wiring.py                        asyncpg pools (primary, replica), partition maintenance,
                                   STORAGE_ERRORS for both stores
  transport/, clients/             GetMatchHistory / GET .../players/{id}/matches, username
proto/leaderboard/v1/              username = 4 (a new number, compatible), GetMatchHistory
tests/test_postgres.py             the SQL against a real PostgreSQL (make test-pg)
tests/test_partitions.py           the hourly partition maintenance, without a database
bench/run_db_benchmark.py          the five steps above
```

The service still depends on interfaces, not on PostgreSQL: `MatchHistory` and `PlayerDirectory`
are protocols in [`service.py`](../src/leaderboard/service.py), so the unit and contract tests use
in-memory versions (the same idea as `fakeredis` in SIS #2), and `tests/test_postgres.py` checks the
real SQL, including that the history query reads only the partitions of its window and that a
match after the last prepared day is stored once the partition maintenance has run.

## 11. Running

```bash
make install            # virtualenv + dependencies (Python 3.12+)
make up                 # Redis, PostgreSQL primary + replica, PgBouncer, schema, both servers
make test               # 62 unit and contract tests; the 5 PostgreSQL tests skip without a DB
make test-pg            # the SQL against the PostgreSQL of `make up` / `make db-up`
make lint
```

Benchmark (only the PostgreSQL part runs in Docker; `brew install postgresql` for `psql`):

```bash
make db-up              # primary, replica, PgBouncer, schema
make bench-db           # own database leaderboard_bench: seeds once (~5 min), then the five
                        # steps (~25 min); results/sis3-db.md, results/sis3-plans/
```

Try the new endpoint (after `make up`):

```bash
curl -s "localhost:8000/v1/games/demo/players/42/matches?limit=5"
```

Ports: primary `5442`, replica `5443`, PgBouncer `6442` (databases `leaderboard` and
`leaderboard_replica` for the service, `leaderboard_bench` and `leaderboard_bench_replica` for the
benchmark), Redis `6380`, gRPC `50051`, REST `8000`. Credentials are development
defaults (`leaderboard` / `leaderboard`) and are not meant for anything else.

## 12. Limitations and next steps (SIS #4)

- Writes are one transaction per match. At the SIS #1 peak they have to be batched: the Kafka
  consumer of SIS #4 inserts hundreds of matches per statement, which also removes the dual write.
- One replica, asynchronous, manual failover; Patroni and more replicas in SIS #4.
- Names are read on every `GetTop`; the SIS #1 cache of the Top-100 with names belongs to SIS #4.
- The measurements share a laptop with other applications (section 7); the ratios between
  variants are what the report relies on, not the absolute numbers.

