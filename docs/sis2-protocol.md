# Game Leaderboard — SIS #2: Protocol implementation

> This is the SIS #2 report (protocol implementation) as it was submitted. The service has
> grown since: SIS #3 added PostgreSQL, so the current way to run it is in the
> [README](../README.md). Numbers below are from the SIS #2 measurements.

Implementation of the leaderboard designed in SIS #1: a **gRPC** service with idempotency,
timeouts and retries, plus a **REST/JSON baseline** with the same endpoints. Both transports
call one shared core, so the measurements compare the protocols and nothing else.

- Language: Python 3.12+ (asyncio), `grpcio`, `FastAPI`, `redis-py`
- Storage: Redis sorted sets (one ZSET per game × window × period)
- Measurements: [`results/sis2-benchmark.md`](../results/sis2-benchmark.md),
  [`results/sis2-native.md`](../results/sis2-native.md)

## 1. Why gRPC

SIS #1 estimated **~60K score writes/s** and **~120K reads/s** at peak. The busiest hops are
*game server → leaderboard service* and *API gateway → leaderboard service*: internal,
high-volume, and both sides are ours. For those hops gRPC fits better than REST/JSON:

| Need from SIS #1 | gRPC (HTTP/2 + protobuf) | REST (HTTP/1.1 + JSON) |
|---|---|---|
| Small messages at 60K–120K RPS | binary protobuf: Top-100 response **3.6× smaller**, write request 2.2× smaller (measured) | field names repeated in every message |
| Many concurrent calls | one HTTP/2 connection, calls multiplexed as streams | one request per connection at a time → a pool of connections |
| Timeouts end to end | the deadline travels with the call; the server knows how long the client will wait | timeout is client-only, the server cannot see it |
| Strict contract shared with the game-server team | `.proto` file, generated code, compile-time types | OpenAPI is optional and not enforced |

WebSocket was rejected already in SIS #1: a 2 s freshness target is met with plain requests, and
50M open connections would be a cost without product value. Players keep the public REST/JSON API
of SIS #1 at the gateway; the gateway authenticates them and talks gRPC to the service. The REST
baseline implements that public API (with one deliberate difference, `/me`, see section 3).

```mermaid
flowchart LR
    P["Player apps"] -- "REST/JSON, public API" --> GW["API gateway<br/>checks the player JWT"]
    GS["Game servers"] -- "gRPC SubmitScore" --> SVC
    GW -- "gRPC GetTop, GetPlayerStanding" --> SVC["Leaderboard service<br/>this repository"]
    SVC -- "Lua write, ZREVRANGE, ZREVRANK" --> R[("Redis<br/>sorted sets")]
    SVC -. "later: SIS 3–4" .-> L[["Kafka, Top-100 cache,<br/>replicas, shards"]]
```

The solid boxes are what SIS #2 implements and measures; the gateway is outside this repository,
and the REST baseline (section 2) stands in for the public API it exposes.

### 1.1 Scope compared with SIS #1

SIS #2 implements the service interface. Parts of the SIS #1 design that belong to later topics
are deliberately left out; the course schedules them for SIS #3–#4:

| SIS #1 design | In this implementation | Why / when |
|---|---|---|
| Score service produces to Kafka (`acks=all`) and answers `202`; an updater consumes and runs `ZADD` | the service writes to Redis itself and still answers `202` | Kafka is week 9 → SIS #4. `202` is kept so the contract does not change when Kafka arrives |
| "An accepted score is never lost" | Redis with AOF `everysec` (compose): a Redis crash can lose up to ~1 s of acknowledged writes | restored by Kafka (`acks=all`, RF 3) in SIS #4 |
| Local Top-100 cache (1 s), Top-K refresher, `top:<game>:<window>` | not implemented: every `GetTop` reads the ZSET | caching is SIS #4 |
| 8 Redis shards by `hash(user_id)`, read replicas | one Redis | SIS #3–#4 |
| Cassandra history, PostgreSQL profiles, `username` in responses | responses carry `user_id` only | storage is SIS #3; the profile join is outside the protocol comparison |

**Capacity against the SIS #1 estimate.** SIS #1 assumed ~5K RPS per leaderboard-service
instance (→ ~30 instances). Measured here, one Python process (one core) serves **GetTop(100)
≈ 1.2K req/s** and **GetStanding ≈ 3.2K req/s** (section 8.2). For a 50/50 mix that is ≈ 1.8K
reads/s per process, so 120K reads/s would need ~70 processes at 100% CPU, ~100 at a sane 70%.
The SIS #1 Top-100 cache is what makes the estimate hold: with it a Top-100 read costs at most as
much as GetStanding, which gives ~55 processes at 70% — about 28 instances of 2 vCPU each, in line
with the ~30 of SIS #1. Writes do more work here than the SIS #1 score service (a Redis write
instead of a Kafka produce): ≈ 4.7K req/s per process, i.e. ~13 processes for 60K writes/s at
100% CPU, ~18 at 70%. Both are inputs for SIS #4.

## 2. Code structure

```
proto/leaderboard/v1/leaderboard.proto   the contract (source of the generated code)
src/leaderboard/
  domain.py          dataclasses and errors shared by everything; no Redis/gRPC/HTTP here
  periods.py         which day / ISO week a moment belongs to → Redis key + TTL
  ranking.py         packs (score, time reached) into one ZSET score: earlier result wins a tie
  repository.py      Redis ZSET reads (ZREVRANGE, ZREVRANK WITHSCORE) and the key naming
  idempotency.py     IdempotentScoreWriter: duplicate check + ZADD GT + remembering the match_id,
                     all in one Lua script (atomic, one round trip)
  service.py         LeaderboardService: validation + business rules, one copy for both protocols
  wiring.py          composition root: builds the service and the bounded Redis pool
  config.py          settings from environment variables
  transport/
    grpc_server.py   gRPC adapter: proto ↔ domain, deadline budget, status codes
    grpc_mapping.py  proto ↔ domain conversions, shared by gRPC server and client
    rest_app.py      REST baseline (FastAPI): same service, same budget, HTTP statuses
    rest_schemas.py  JSON bodies, shared by REST server and client
  clients/
    base.py          LeaderboardClient interface: both clients are interchangeable
    retry.py         RetryPolicy + Retrier: timeout per attempt, total budget, backoff with jitter
    grpc_client.py   deadline per attempt, retries on UNAVAILABLE / DEADLINE_EXCEEDED
    rest_client.py   timeout per attempt, retries on connection errors / 502 / 503 / 504
  v1/                generated by grpc_tools.protoc (do not edit, run `make proto`)
bench/
  run_benchmark.py   end-to-end: our Python clients against both servers
  run_native.py      server-side: ghz (gRPC) and oha (HTTP), saturation and fixed-rate runs
tests/               49 tests: units + the same contract tests against both transports
```

How the layers call each other (arrows point at the dependency):

```mermaid
flowchart TB
    subgraph clients["clients/"]
        GC["GrpcLeaderboardClient"]
        RC["RestLeaderboardClient"]
        RT["Retrier<br/>attempt timeout, total budget, backoff"]
        GC --> RT
        RC --> RT
    end
    subgraph transport["transport/ — thin adapters"]
        GSV["grpc_server.py<br/>proto ↔ domain, client deadline"]
        RA["rest_app.py<br/>JSON ↔ domain, fixed budget"]
    end
    GC -- "HTTP/2 + protobuf, :50051" --> GSV
    RC -- "HTTP/1.1 + JSON, :8000" --> RA
    GSV --> SVC["LeaderboardService — service.py<br/>validation, fingerprint, windows"]
    RA --> SVC
    SVC --> PR["periods.py, ranking.py<br/>pure functions, no I/O"]
    SVC --> W["IdempotentScoreWriter — idempotency.py<br/>one Lua script per write"]
    SVC --> REP["LeaderboardRepository — repository.py<br/>reads"]
    W --> R[("Redis")]
    REP --> R
    WIRE["wiring.py — composition root"] -. "builds with Settings" .-> SVC
```

`domain.py` (dataclasses and errors) is used by every box and is left out of the picture. Nothing
below `transport/` imports gRPC, FastAPI or protobuf, which is why one `LeaderboardService` serves
both protocols and the same contract tests run against both.

The transports are thin adapters: they only translate messages and errors. Adding a third
protocol (for example GraphQL or WebSocket) would mean a new adapter, not a new copy of the logic.

## 3. API

| Operation | gRPC | REST baseline |
|---|---|---|
| Submit a match result | `SubmitScore` | `POST /v1/games/{game}/scores`, body `{match_id, user_id, score, played_at}` → `202` |
| Top-K page | `GetTop` | `GET /v1/games/{game}/leaderboards/{daily\|weekly\|alltime}?limit=&offset=` |
| Rank + neighbours | `GetPlayerStanding` | `GET /v1/games/{game}/leaderboards/{window}/players/{user_id}?around=` |

As in the SIS #1 contract, REST carries the `match_id` in the body. The standard
`Idempotency-Key` header is optional; when it is sent it must equal `match_id`, otherwise `400`.

Limits: `limit ≤ 100`, `offset + limit ≤ 1000`, `around ≤ 50`, `0 ≤ score ≤ 900 719 924`
(the composite score must stay below 2^53 to be exact in a Redis double).

Defaults are the same in both protocols: `limit = 100`, `around = 5`. In the `.proto` these fields
are `optional`: plain proto3 cannot tell "not sent" from `0`, so without `optional` a gRPC client
that omits `limit` would ask for 0 entries and get `INVALID_ARGUMENT`, while REST would return 100.

**`/me` → `/players/{user_id}`.** SIS #1 exposes `/me` to players, with the `user_id` taken from
the JWT. The gateway validates the token and calls the service with that id, so the service takes
the id explicitly and has no authentication of its own.

**Schema evolution.** The package is versioned (`leaderboard.v1`). Only compatible changes go into
it: new fields under new numbers, never a renumbered or reused number, removed fields marked
`reserved`. Making an existing scalar `optional` (as above) does not change the wire format, so
old clients keep working. A breaking change would go into `leaderboard.v2`, served next to v1.

## 4. Idempotency

A game server may send the same result twice: its request timed out but actually succeeded, or
the client retried after a network error. Every submission carries the `match_id`.

```mermaid
sequenceDiagram
    autonumber
    participant C as Game server<br/>GrpcLeaderboardClient
    participant S as gRPC server
    participant L as LeaderboardService
    participant R as Redis
    C->>S: SubmitScore(match_id m-1, score 9910), deadline 150 ms
    S->>L: submit_score, budget = min(client deadline, 100 ms)
    L->>L: validate, fingerprint = sha256(user_id | score | played_at)
    L->>R: EVALSHA write script (idem key + 3 leaderboard keys)
    R-->>L: applied: ZADD GT done, match_id remembered
    L-->>S: replayed = false
    S--xC: the reply is lost or comes after 150 ms
    Note over C: DEADLINE_EXCEEDED is transient, so retry<br/>after a random backoff pause
    C->>S: the same SubmitScore, new deadline
    S->>L: submit_score
    L->>R: EVALSHA write script
    R-->>L: replayed: same fingerprint, nothing written
    L-->>S: replayed = true
    S-->>C: OK, replayed = true
    Note over C,R: same match_id with another score → conflict → ALREADY_EXISTS / 409, never retried
```

The service computes a fingerprint of the payload, `sha256(user_id | score | played_at)`, and
calls one **Lua script** in Redis (`idempotency.py`):

```lua
local known = redis.call('GET', KEYS[1])                 -- idem:{game}:{match_id}
if known then
  if known == ARGV[1] then return 'replayed' end         -- same payload: acknowledge, write nothing
  return 'conflict'                                      -- same match_id, other payload
end
for each window: ZADD <lb key> GT <composite> <user_id>  -- daily, weekly, all-time
                 EXPIRE <lb key> <ttl> NX                -- daily 2 d, weekly 14 d, all-time none
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])        -- remember the match for 24 h
return 'applied'
```

| Outcome | gRPC | REST |
|---|---|---|
| `applied` | `replayed = false` | `202`, `"replayed": false` |
| `replayed` | `replayed = true` | `202`, `"replayed": true` |
| `conflict` | `ALREADY_EXISTS` | `409 Conflict` |

The keys one applied submission touches (game `demo`, played on 2026-10-31):

```mermaid
flowchart LR
    S["SubmitScore<br/>user 42, score 9910, match m-1"] --> I["idem:demo:m-1<br/>STRING = fingerprint, TTL 24 h"]
    S --> D["lb:demo:daily:2026-10-31<br/>ZSET, TTL 2 days"]
    S --> W["lb:demo:weekly:2026-W44<br/>ZSET, TTL 14 days"]
    S --> A["lb:demo:alltime:all<br/>ZSET, no TTL"]
```

Each ZSET member is the `user_id`; its score is the composite of `ranking.py`: the game score
times 10^7 plus how early in the window it was reached, so an equal score reached earlier ranks
higher.

**Why a script.** Redis runs a script atomically: no other command runs between the check and the
write. The first version did `GET`, then the `ZADD`s, then `SET NX` as three separate commands.
Two requests with the same `match_id` but **different** scores could then both pass the `GET` and
both be written. With the script exactly one wins and the other gets `conflict`; this is covered by
`test_concurrent_requests_with_one_match_id_write_only_one_payload`. Against a real Redis 20
concurrent copies of one request produced one `applied` and 19 `replayed`. The script is also one
round trip instead of three.

**Why `ZADD GT` still matters.** The idempotency key lives 24 h. A duplicate that arrives later
passes the check, but `GT` only raises a score, so it still cannot lower the player's best result.

## 5. Timeouts

All values come from the SIS #1 latency budget: **p99 < 200 ms end to end, < 50 ms in the service**.

| Layer | Default | Why this value | On expiry |
|---|---|---|---|
| Client, one attempt | 150 ms | the server gives up at 100 ms, plus network | `DEADLINE_EXCEEDED` / `httpx.TimeoutException` → retried |
| Client, whole call with retries | 400 ms | a slow call fails fast instead of piling up three full timeouts | the last error is raised |
| Server budget per request | `min(client deadline, REQUEST_TIMEOUT_SECONDS=0.1)` | twice the 50 ms service target; past it the answer cannot fit 200 ms anyway | `DEADLINE_EXCEEDED` / `504` |
| Redis command (socket) | `REDIS_TIMEOUT_SECONDS=0.08` | a ZSET command takes < 1 ms, but asyncio event-loop lag and a Redis fork for an RDB snapshot also count; 50 ms failed a burst of healthy requests | `UNAVAILABLE` / `503` |
| Waiting for a pooled Redis connection | same 80 ms, pool of `REDIS_MAX_CONNECTIONS=50` | ends before the 100 ms request budget | `UNAVAILABLE` / `503` |

The Redis timeout (80 ms) is shorter than the request budget (100 ms) on purpose: a dead Redis is
then reported as `UNAVAILABLE`, which says what is wrong, rather than as a generic timeout.

How the budgets nest during one call in which Redis stalls once:

```mermaid
sequenceDiagram
    participant C as Client Retrier
    participant S as Server
    participant R as Redis
    Note over C: the 400 ms budget for the whole call starts
    C->>S: attempt 1, deadline = min(150 ms, time left)
    Note over S: budget = min(client deadline, 100 ms)
    S->>R: ZADD ... with an 80 ms socket timeout
    R--xS: no answer within 80 ms
    S-->>C: UNAVAILABLE after about 80 ms
    Note over C: pause = random(0, min(100 ms, 20 ms × 2^attempt))<br/>give up now if the pause would end past 400 ms
    C->>S: attempt 2, deadline = min(150 ms, time left)
    S->>R: ZADD ...
    R-->>S: reply in under 1 ms
    S-->>C: OK
```

The gRPC client sends a new deadline with **every attempt**, and the server reads it with
`context.time_remaining()`: if the client will only wait 40 ms, the server stops after 40 ms
instead of finishing work nobody is waiting for. A REST server cannot see the client's timeout,
so it can only apply its own fixed budget.

The Redis pool is a `BlockingConnectionPool`: under a burst a request waits for a free connection
(bounded by the timeout) instead of failing at once or opening an unlimited number of connections.
The first benchmark run hit exactly this — the default pool raised `MaxConnectionsError`.

## 6. Retries

`clients/retry.py` is shared by both clients:

- **What is retried:** only transient failures — gRPC `UNAVAILABLE`, `DEADLINE_EXCEEDED`;
  HTTP connection errors, timeouts, `502/503/504`. Client errors (`INVALID_ARGUMENT`, `404`, `409`)
  are never retried: repeating them cannot succeed.
- **How many:** at most 3 attempts, and all of them together within **400 ms**. Every attempt gets
  150 ms, cut down to what is left of the 400 ms; if the next pause would cross the 400 ms, the
  client gives up at once. So retries can at most triple the load on a struggling server, and a
  caller never waits longer than 400 ms.
- **Pause:** exponential backoff with full jitter, `random(0, min(100 ms, 20 ms × 2^attempt))`.
  The randomness spreads the retries of many clients, so a recovering server is not hit by all of
  them in the same millisecond (thundering herd).
- **Why it is safe for writes:** `SubmitScore` is idempotent by `match_id` (section 4).

Status mapping, identical in both directions (server raises, client re-raises the same domain error):

| Domain error | gRPC | HTTP |
|---|---|---|
| `InvalidRequestError` | `INVALID_ARGUMENT` | `400` |
| `IdempotencyConflictError` | `ALREADY_EXISTS` | `409` |
| `PlayerNotRankedError` | `NOT_FOUND` | `404` |
| Redis unavailable | `UNAVAILABLE` (retried) | `503` (retried) |
| Budget exhausted | `DEADLINE_EXCEEDED` (retried) | `504` (retried) |

## 7. Running

```bash
make install            # virtualenv + dependencies (Python 3.12+)
make test               # 49 tests, no Redis needed (fakeredis with Lua support)
make lint               # ruff
make up                 # Redis 7.4 + gRPC server (:50051) + REST server (:8000) in Docker
```

Without Docker (`make serve-grpc` / `make serve-rest`, Redis address from `REDIS_URL`): see the
benchmark setup below.

Try it:

```bash
curl -X POST localhost:8000/v1/games/demo/scores \
  -H 'Content-Type: application/json' \
  -d '{"match_id": "m-1", "user_id": 42, "score": 9910, "played_at": "2026-10-30T05:00:00Z"}'

ghz --insecure --proto proto/leaderboard/v1/leaderboard.proto --import-paths proto \
  --call leaderboard.v1.LeaderboardService.GetTop \
  -d '{"game_id": "demo", "window": "WINDOW_DAILY", "limit": 10}' -n 1 localhost:50051
```

Environment variables: `REDIS_URL`, `GRPC_PORT`, `HTTP_PORT`, `REQUEST_TIMEOUT_SECONDS`,
`REDIS_TIMEOUT_SECONDS`, `REDIS_MAX_CONNECTIONS`, `IDEMPOTENCY_TTL_SECONDS`, `GAME_EPOCH`.

Benchmarks (`brew install redis ghz oha`). The measurements run without Docker, because Docker
Desktop on macOS adds a VM network hop. Start each in its own terminal:

```bash
make bench-redis        # throwaway Redis on :6390 without RDB/AOF (snapshot forks stall it)
make serve-grpc         # gRPC server against it
make serve-rest         # REST server against it
make bench              # seeds 50 000 players, then our Python clients, 5 000 requests per series
make bench-native       # ghz and oha: saturation + fixed rate, 3 repeats each (~8 min)
```

## 8. Measurements

**Setup:** Apple Silicon laptop (4 performance + 4 efficiency cores), macOS; Python 3.14.6;
one process per server; Redis 8.10.2 on localhost without persistence; ghz 0.121.0,
oha 1.16.0; 50 000 players in today's leaderboard. The load generators, both servers and Redis
share the machine with everyday apps (load average ≈ 4.7 during the run), so absolute numbers are
a lower bound and the tails are noisy (8.6).

Two modes, each repeated 3 times with the protocols alternating; the tables show medians:

- **Saturation**: closed loop, 32 requests always in flight. Gives the capacity. The latency in
  this mode is mostly queueing: by Little's law p50 ≈ 32 / throughput (32 / 1 245 req/s =
  25.7 ms vs a measured 24.8 ms for GetTop), so it does not compare protocols.
- **Fixed rate**: open loop at 50% of the lower of the two capacities, 15 s per run. Requests
  are sent on schedule whether or not earlier ones have finished (ghz `--async`,
  oha `--latency-correction`), so slow responses are not hidden (coordinated omission).

ghz sends all calls over **one** HTTP/2 connection; oha keeps **32** HTTP/1.1 keep-alive
connections. Writes use a new `match_id` per request (ghz templates, oha body lines), plus a
separate replay series with one fixed `match_id`.

```mermaid
flowchart LR
    subgraph load["load generators"]
        GHZ["ghz<br/>1 HTTP/2 connection"]
        OHA["oha<br/>32 HTTP/1.1 keep-alive connections"]
        PY["run_benchmark.py<br/>our grpcio and httpx clients"]
    end
    GHZ --> G["leaderboard-grpc :50051<br/>1 process"]
    OHA --> H["leaderboard-rest :8000<br/>1 process"]
    PY --> G
    PY --> H
    G --> R[("redis-server :6390<br/>no RDB, no AOF")]
    H --> R
```

Both servers run the same `LeaderboardService` against the same Redis, so any difference between
the two columns of a table comes from the protocol stack: framing, serialization and connections.

### 8.1 Payload size (message body)

| Message | Protobuf, B | JSON, B | JSON / Protobuf |
|---|---|---|---|
| SubmitScore request | 44 | 98 | 2.23× |
| GetTop(100) response | 1 174 | 4 193 | **3.57×** |
| GetStanding(±5) response | 150 | 523 | 3.49× |

Both request bodies contain `match_id` (the first version of this table measured the JSON body
without it, because it travelled in a header, which flattered JSON). JSON repeats every field
name (`"rank"`, `"user_id"`, `"score"`) in all 100 entries; protobuf sends a one-byte field tag
and varint-encoded numbers. On top of the body, every HTTP/1.1 response carries ~125 B of
plain-text headers, while HTTP/2 compresses repeated headers with HPACK (not measured separately).

**At the SIS #1 load** (assuming half of 120K reads/s are Top-100): JSON ≈ 60K × 4 193 B ≈
**252 MB/s (~2 Gbit/s)**, protobuf ≈ 60K × 1 174 B ≈ **70 MB/s**. The saving is on the internal
gateway → service hop, which SIS #1 spreads over 3 availability zones (cross-AZ traffic is
billed). Players still receive JSON from the gateway; converting it there costs gateway CPU.

### 8.2 Saturation: capacity

| Scenario | gRPC, req/s | REST, req/s | p50 gRPC / REST, ms |
|---|---|---|---|
| GetTop(100) | 1 245 | 1 173 | 24.8 / 25.7 |
| GetStanding(±5) | 3 233 | 2 986 | 9.8 / 9.9 |
| SubmitScore (new match) | 4 834 | 4 716 | 6.3 / 6.3 |
| SubmitScore (replay) | 4 586 | 4 368 | 6.4 / 7.1 |

No request failed in saturation runs (3 × 5 000 per row).

### 8.3 Fixed rate: latency at 50% load

| Scenario | rate, req/s | p50 gRPC / REST, ms | p99 gRPC / REST, ms | p99 over the repeats: gRPC · REST, ms |
|---|---|---|---|---|
| GetTop(100) | 586 | 1.24 / 1.14 | 37.2 / 12.5 | 4.4–344 · 12.5–72.6 |
| GetStanding(±5) | 1 493 | **0.50 / 0.96** | 3.8 / 19.7 | 2.9–52.7 · 5.6–250 |
| SubmitScore (new match) | 2 357 | **0.40 / 1.03** | 19.7 / 18.3 | 18.0–21.5 · 6.3–68.5 |
| SubmitScore (replay) | 2 184 | **0.38 / 1.00** | 12.4 / 37.9 | 6.1–17.9 · 26.1–143 |

Full tables, including p95 and failed requests, are in
[`results/sis2-native.md`](../results/sis2-native.md).

### 8.4 End to end: our Python clients

| Scenario | Protocol | p50, ms | p99, ms | req/s |
|---|---|---|---|---|
| SubmitScore | gRPC | 6.1 | 8.3 | 5 165 |
| SubmitScore | REST | 39.6 | 311.6 | 520 |
| GetTop(100) | gRPC | 24.8 | 47.3 | 1 231 |
| GetTop(100) | REST | 38.2 | 265.6 | 547 |
| GetStanding(±5) | gRPC | 9.7 | 17.2 | 3 187 |
| GetStanding(±5) | REST | 28.5 | 183.8 | 742 |

Here the clients make one attempt with a 10 s timeout, so a slow request is recorded as slow
instead of being cut off and retried.

### 8.5 What the numbers say

1. **Payload: gRPC wins clearly and deterministically**: 3.6× smaller read responses, 2.2×
   smaller writes; ~180 MB/s less internal traffic at the SIS #1 peak.
2. **Capacity: a tie.** The two protocols are within ~10% of each other. In this session gRPC
   is slightly ahead in all four rows; in an earlier one REST was ahead on writes.
   Each server is one Python process and is CPU-bound on application work (building and
   serializing 100 entries ≈ 0.8 ms of CPU, i.e. ~1 250 req/s), not on the protocol.
3. **Latency at a normal load: gRPC is faster for small messages.** At 50% load the p50 of
   GetStanding and SubmitScore is 0.4–0.5 ms over gRPC vs ~1.0 ms over REST; for GetTop(100)
   the two are equal, because serializing 100 entries dominates. The same ordering appeared in
   two earlier measurement sessions. Part of the ~0.3 ms gap may come from the tools themselves
   (ghz vs oha), so it is a direction, not a precise number.
4. **End to end, gRPC looks 1.5–6.5× faster (p50) with 2–10× the throughput, but most of that
   is the client library.** `grpcio` runs
   its transport in a C core; `httpx` is pure Python. With native load generators (8.2) the
   difference disappears. It is still a real effect for Python callers, but a property of the
   client, not of HTTP/1.1. (The first version of the REST client also kept only 20 keep-alive
   connections for 32 concurrent requests; the pool was enlarged to 64.)
5. **Conclusion:** gRPC is the right choice for the internal hops because of message size, one
   multiplexed connection and deadline propagation. It does not make the server itself faster:
   capacity is set by Python CPU, and scaling it (more processes, the Top-100 cache) is SIS #4.

### 8.6 What the numbers do not say: p99

The p99 at fixed rate is **not conclusive on this machine**. Between repeats of the same series
it ranges from a few milliseconds to a few hundred (gRPC GetTop: 4.4–344 ms; REST GetStanding:
5.6–250 ms; an earlier session saw over a second), the ranges of the two protocols overlap, and
which protocol has the lower p99 changes from row to row and between sessions. The Redis slowlog
recorded commands taking over 10 ms that normally take microseconds: the cause is the shared
laptop (load average ≈ 4.7 during this run), not the protocol. The first sessions used a Redis
with RDB snapshots (`save 60 10000`), which forked in the middle of the series; the throwaway
Redis without persistence (`make bench-redis`) removed that, but not the CPU contention.
A trustworthy p99 needs dedicated hardware; it is planned for the Kubernetes load test of SIS #4.

**Failed requests.** Out of all requests in this session, 2 failed: 2 of 26 370 GetTop(100) calls
over gRPC at fixed rate (3 × 586 req/s × 15 s). The server log shows the reason for both:
`redis.exceptions.TimeoutError: Timeout reading from localhost:6390` — the Redis reply did not
arrive within the 80 ms socket timeout (section 5), so the server answered `UNAVAILABLE`. An
earlier session had 3 failed REST `SubmitScore` calls at fixed rate, with the same kind of
stall (p99 of that series up to 323 ms); three re-runs of 11 850 requests each did not repeat it.
This is the timeout design working as intended, not lost data:

- the request is shed instead of holding a worker past the budget (fail fast);
- `UNAVAILABLE` / `503` / `504` are retryable, and the benchmark clients make a single attempt on
  purpose (8.4). A real client retries within its 400 ms budget (section 6), and for writes the
  retry is safe because of the `match_id` (section 4);
- a failed write is never half-done: Redis runs the Lua script as a whole, so the three
  leaderboards and the `match_id` change together or not at all. If the script did run and only
  the reply came too late, the retry is answered as `replayed`.

## 9. Limitations and next steps

- One Redis instance, no sharding: per SIS #1 discussion, sharding is the last resort; replicas
  and a smaller exact leaderboard come first (SIS #3–#4). If Redis is ever clustered, the Lua
  script touches four keys at once, so they would need a common hash tag to live in one slot.
- Authentication (player JWT, game-server service token) is assumed at the API gateway and is not
  part of this service.
- One server process per protocol; horizontal scaling and load balancing are SIS #4.
- No Kafka between the service and Redis yet, so durability is limited to Redis AOF (1.1).
- Retries are bounded (3 attempts, 400 ms) but not adaptive; a retry budget or a circuit breaker
  that stops retrying while the server is failing belongs to the resilience patterns of SIS #4.
- `GetPlayerStanding` reads the rank and then the neighbours in two commands. A score update
  between them can shift ranks inside one response by a position; this is accepted under the AP
  choice of SIS #1 (eventual consistency, freshness ≤ 2 s).

## 10. AI usage

Claude Code (Anthropic) was used as a pair programmer: it drafted the code, tests, benchmark
scripts and this report from my design decisions, and a second session reviewed the result and
found the idempotency race and the proto3 default bug described above. Every number here comes
from benchmark runs on my machine, not from the model.
