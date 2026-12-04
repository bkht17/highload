# Game Leaderboard — SIS #4: Scale-out and resilience

SIS #4 extends the leaderboard with **asynchronous processing through Kafka**, **caching** and
**resilience patterns** (rate limiting, timeouts, retries with backoff, circuit breaker, bulkhead,
load shedding, graceful degradation), deploys it to **Kubernetes** with a **HorizontalPodAutoscaler**,
runs a **load test** against it and analyses the **bottleneck**. Every change is measured before
and after.

- Design (SIS #1): [Game Leaderboard — System Design](https://claude.ai/artifact/2uf3mRdtTTXF3ME17yWmmc)
  — SIS #4 implements its write path (Kafka, two consumer groups, 202 Accepted) and its caches
- Protocol (SIS #2): [docs/sis2-protocol.md](docs/sis2-protocol.md) · Database (SIS #3):
  [docs/sis3-database.md](docs/sis3-database.md)
- Measurements: [results/sis4-bench.md](results/sis4-bench.md) (caching, Kafka, resilience),
  [results/sis4-k8s.md](results/sis4-k8s.md) (load test in Kubernetes; earlier runs:
  [before](results/sis4-k8s-before.md), [after the probe fix](results/sis4-k8s-probes.md))

## Results at a glance

Local measurements: medians of 3 runs, 16 concurrent writers or 64 concurrent readers.

| Change | Measured on | Before | After |
|---|---|---|---|
| Writes through Kafka instead of Redis + PostgreSQL in the request | `SubmitScore` | p50 5.61 ms, 2 342 /s | p50 3.28 ms, 2 885 /s |
| A batch of 500 matches per statement | PostgreSQL writer | 5 316 matches/s (one statement each) | **14 456 matches/s** (×2.7) |
| Top-100 cache (1 s) + names cache (60 s) | `GetTop` | 778 name queries/s on PostgreSQL | 30 page loads in 30 s, hit ratio 1.00000 |
| Circuit breaker + bulkhead | `GetMatchHistory` while PostgreSQL hangs | every call waits 81 ms (p50) to fail | refused in 0.01 ms |
| Kafka as a buffer | 20 000 matches while the PostgreSQL writer is down | — | writes unaffected (p50 1.91 ms), backlog caught up in 2.7 s |
| Kafka producer `linger_ms` 5 → 0 | produce latency, 16 concurrent | p50 7.5 ms, 1 910 /s | p50 1.1 ms, 11 628 /s |
| Probes, limits, realistic client (3 runs) | k6 ramp 300 → 3 000 req/s, HPA 2–6 pods | 12 % of calls OK, pods restarted | **91 % OK**, no restarts, ~1 800 req/s at p99 ≤ 330 ms |

## 1. Architecture after SIS #4

```mermaid
flowchart LR
    GS["Game servers"] -- "SubmitScore" --> API
    GW["API gateway"] -- "GetTop, GetPlayerStanding,<br/>GetMatchHistory" --> API
    subgraph K8S["Kubernetes, HPA 2–6 pods"]
        API["Leaderboard API<br/>rate limit · load shedding<br/>Top-100 cache 1 s · names cache 60 s"]
    end
    API -- "1. claim match_id<br/>(Lua)" --> R[("Redis")]
    API -- "2. publish, acks=all" --> K[["Kafka topic score-events<br/>8 partitions, key = game:user"]]
    K -- "group leaderboard-redis" --> RU["Redis updater<br/>ZADD GT, pipelined"]
    K -- "group leaderboard-postgres" --> PW["PostgreSQL writer<br/>one statement per batch"]
    RU --> R
    PW --> P[("PostgreSQL")]
    API -- "ranks" --> R
    API -- "names, history<br/>circuit breaker + bulkhead" --> P
```

The write path is now asynchronous: the API only checks the match and stores it in **Kafka**, the
durable log, and answers `202 Accepted` (gRPC: OK). Two **consumer groups** build the two stores
from that log, as SIS #1 designed (W4–W7). The read path is unchanged except for the caches and the
protection around PostgreSQL.

## 2. Asynchronous writes through Kafka

```mermaid
sequenceDiagram
    autonumber
    participant C as Game server
    participant A as API pod
    participant R as Redis
    participant K as Kafka
    participant U as Redis updater
    participant W as PostgreSQL writer
    C->>A: SubmitScore(match m-1)
    A->>R: claim match_id (Lua: GET + SET, atomic)
    R-->>A: applied / replayed / conflict
    alt conflict
        A-->>C: ALREADY_EXISTS / 409, nothing published
    else applied or replayed
        A->>K: produce, acks=all, idempotent producer
        K-->>A: acknowledged
        A-->>C: OK, replayed = false / true (202 Accepted)
        K-->>U: batch of up to 500 events
        U->>R: ZADD GT for each window, one pipeline
        K-->>W: the same batch, independently
        W->>W: one INSERT … unnest(…) for the batch
    end
```

- **What the client waits for.** Only the claim in Redis (well under a millisecond) and the Kafka
  acknowledgement. From that moment the match survives the loss of the API, of Redis and of
  PostgreSQL ([`scorelog.py`](src/leaderboard/scorelog.py)). PostgreSQL is no longer on the request
  path: a slow or failed database cannot slow or fail a write (section 4, step 5).
- **Duplicates and conflicts stay where they were** ([`idempotency.py`](src/leaderboard/idempotency.py)).
  The Lua script that in SIS #2 checked the `match_id` *and* ran the ZADDs now only claims the
  `match_id` atomically; a conflicting payload is refused before it reaches Kafka, so both stores
  see one payload per match. A **replay is published again** on purpose: if the first attempt
  claimed the `match_id` and then failed to reach Kafka, the retry is the only chance to publish it.
- **Partition key `game:user`** ([`events.py`](src/leaderboard/events.py)), as SIS #1 chose
  `user_id`: one player's results stay in order in one partition, and players spread evenly over
  the 8 partitions, which are the unit of consumer parallelism (up to 8 consumers per group).
- **The producer** is idempotent (`enable_idempotence`, which forces `acks=all`): a batch resent
  by the producer after a network error is not stored twice.
- **At-least-once consumers** ([`consumer.py`](src/leaderboard/consumer.py)). A batch is applied
  first and its offsets are committed after; a crash in between redelivers it. Both projections
  are **idempotent**, so a redelivered batch changes nothing: `ZADD GT` only raises a score, and
  PostgreSQL stores an event once (`ON CONFLICT DO NOTHING`) and only raises a best result.
  Transient store errors are retried with capped exponential backoff and full jitter, and nothing
  is committed meanwhile, so no event is skipped. An unreadable event (a **poison message**) is
  logged, counted and skipped: retrying it would block its partition forever.
- **Two groups, not one.** The Redis updater and the PostgreSQL writer read the topic
  independently: a PostgreSQL outage delays only the history copy, while the leaderboard keeps
  updating, and each group scales on its own (SIS #1).
- **Batching in the PostgreSQL writer** ([`history.py`](src/leaderboard/history.py),
  `RECORD_MANY_SQL`). SIS #3 found one transaction per match to be the write limit. The writer
  now inserts a whole batch in one statement (`unnest` of arrays): one round trip, one transaction,
  one WAL flush for up to 500 matches. Duplicates inside a batch are handled (`DO NOTHING` for the
  events, `GROUP BY … max()` for the best results, because an upsert may not touch one row twice).
- **A measurement that reversed a setting.** The producer started with `linger_ms = 5`, the usual
  advice for throughput. Measured with 16 concurrent writers it made things worse: p50 7.5 ms and
  1 910 produce/s against 1.1 ms and 11 628 /s with `linger_ms = 0`. With 16 requests over 8
  partitions a 5 ms linger rarely fills a batch and only adds its 5 ms; aiokafka batches anyway,
  because it sends one request per partition at a time.

**Trade-offs.** The leaderboard is eventually consistent: a match appears after the consumers
apply it (the consumer lag; under 1 s in every run here, within the 2 s freshness of SIS #1), so a
player may not see their own result on the next screen at once. Kafka runs here as one broker; in
production it is three brokers with replication factor 3 and `min.insync.replicas = 2`, so that
`acks=all` means "on two machines". Exactly-once would need Kafka transactions plus storing offsets
in the target store; idempotent consumers give the same result more cheaply.

## 3. Caching

| Cache | Where | TTL | Why |
|---|---|---|---|
| Top-100 page (ranks + names) | each API process ([`cache.py`](src/leaderboard/cache.py), `TtlCache`) | 1 s | the Top-100 is one hot key read by every player |
| Player names | each API process (`CachedPlayerDirectory`) | 60 s | names change rarely; every page needs 100 of them |

- **Cache-aside**: the reader looks in the cache and loads from the store on a miss.
- **Single-flight against a cache stampede**: when an entry expires, the first request starts the
  load and the others await the same task, so the store sees one query per key and TTL in a process.
  The load is shielded: a waiting request that times out does not cancel it for the others.
- **In the process, not in Redis**: 60K Top-100 reads per second on one Redis key would saturate
  one Redis thread (SIS #1); a local copy turns them into one rebuild per second per pod.
- **Staleness is bounded by the TTL**: a page is at most 1 s older than Redis, inside the 2 s budget.
  Unknown players are cached too (as no name), so a page of new players does not hit the database on
  every request; names missing during a database outage are *not* cached (the degradation wraps the
  cache, section 4).

Measured on `GetTop` with 64 readers (step 3): without the caches every page costs a Redis read and a
PostgreSQL query (778 name queries/s); with them the 30-second run made **30 page loads** — one per
second — and served everything else from memory (hit ratio 1.00000, a hit takes about 3 µs). The
latency columns of steps 3–4 include the queueing of 64 readers on the benchmark's own event loop
(Little's law: p50 ≈ 64 / throughput), so throughput is the figure to compare there.

## 4. Resilience patterns

| Pattern | Where | Protects against | Measured |
|---|---|---|---|
| Timeouts | 100 ms request budget, 80 ms per Redis / PostgreSQL / Kafka call (SIS #2–3) | a slow dependency holding a request | — |
| Retries with exponential backoff and full jitter | clients ([`retry.py`](src/leaderboard/clients/retry.py)), consumers | transient errors; jitter avoids retry storms | — |
| Rate limiter (token bucket per game) | `SubmitScore` ([`resilience.py`](src/leaderboard/resilience.py)) | one game server flooding Kafka | `RESOURCE_EXHAUSTED` / 429 + `Retry-After` |
| Circuit breaker | PostgreSQL reads ([`protected.py`](src/leaderboard/protected.py)) | waiting on a database that keeps failing | history refused in 0.01 ms instead of 81 ms |
| Bulkhead | at most 20 history queries per pod | slow PostgreSQL taking every request slot | — |
| Graceful degradation | names | a database outage failing the leaderboard | `GetTop` served from Redis without names |
| Load shedding | at most 64 calls in flight per pod (gRPC server) | an overloaded pod queueing until its probes fail | `RESOURCE_EXHAUSTED` |
| Load levelling (queue) | Kafka between API and stores | a store outage or a slow store | writer down: writes unaffected, backlog of 20 000 caught up in 2.7 s |
| Health probes, graceful shutdown, PodDisruptionBudget | Kubernetes (section 5) | traffic to dead or stopping pods | — |

**Circuit breaker.** Closed: calls go through and consecutive failures are counted. After 5 in a row
it opens: calls are refused at once (`UNAVAILABLE`, retried by clients later) for 5 s. Then one trial
call (half-open) decides: success closes it, failure opens it again. Names and history share one
breaker, because they read the same database.

**A breaker needs its own timeout — found by the benchmark.** In the first run with PostgreSQL
frozen the breaker never opened. A hung database does not fail calls; they wait — for the query
timeout, and before that for a free pooled connection, which has no timeout. The 100 ms request
budget cancelled them first, and a cancelled call is not a failure the breaker can count. The
breaker now bounds every call with its own timeout (80 ms, shorter than the budget; the same idea
as Resilience4j's TimeLimiter), so a hang counts as a failure.

Measured with PgBouncer frozen (step 4; a frozen container keeps connections open and answers
nothing, the worst case for timeouts):

| PostgreSQL hangs | Unprotected (no breaker, no bulkhead) | Circuit breaker + bulkhead |
|---|---|---|
| `GetMatchHistory` | p50 81 ms to fail, 772 calls/s | p50 0.01 ms to fail, 157 903 calls/s |
| `GetTop` (names degrade to empty) | 745 pages/s | 1 675 pages/s |

Without protection every history call holds a connection and an event-loop slot for 80 ms only to
fail; with it the refusal is immediate and `GetTop` keeps more than twice the throughput. The
breaker cannot do better than the trial calls it lets through every 5 s, which is why `GetTop`
still shows a tail while the database is down.

**Kafka as a buffer** (step 5). With the PostgreSQL writer stopped, 20 000 matches were submitted at
p50 1.91 ms and 6 580/s — the API does not notice the outage. The events waited in Kafka; after the
writer was started again it applied the backlog in 2.7 s (7 434 matches/s).

## 5. Kubernetes

```mermaid
flowchart TB
    K6["k6 on the host"] -- "NodePort 30051" --> SVC
    subgraph NS["namespace leaderboard (kind, one node)"]
        SVC["Service leaderboard-api"] --> D["Deployment leaderboard-api<br/>2–6 pods, gRPC probes"]
        HPA["HorizontalPodAutoscaler<br/>CPU 70 % of request"] -. "scales" .-> D
        PDB["PodDisruptionBudget<br/>minAvailable 1"] -. "guards" .-> D
        D --> REDIS["Deployment redis"]
        D --> KAFKA["StatefulSet kafka<br/>+ volume, headless Service"]
        D --> PG["StatefulSet postgres<br/>+ volume, schema ConfigMap"]
        KAFKA --> CU["Deployments redis-updater,<br/>pg-writer"]
        CU --> REDIS
        CU --> PG
    end
    MS["metrics-server"] -. "pod CPU" .-> HPA
```

[`deploy/k8s/`](deploy/k8s/) — `kubectl apply -k deploy/k8s` after `make k8s-cluster`:

- **kind** (Kubernetes in Docker) gives a real cluster on the laptop from one file
  ([`kind-cluster.yaml`](deploy/k8s/kind-cluster.yaml)); **metrics-server** feeds the HPA with pod CPU.
- **Stateless API as a Deployment** ([`api.yaml`](deploy/k8s/api.yaml)): `requests` 500m CPU /
  128 Mi, `limits` 1 CPU / 256 Mi (Burstable QoS); rolling update with `maxSurge 1, maxUnavailable 0`;
  configuration from a ConfigMap, credentials from a Secret.
- **Native gRPC probes** against `grpc.health.v1`: startup (up to 60 s), readiness (every 2 s, quick
  to take a pod out of the Service), liveness (restarts a pod only after a minute without answers).
- **Graceful shutdown**: on SIGTERM the pod reports `NOT_SERVING`, keeps answering for 5 s while
  readiness takes it out of the endpoints, then stops taking calls and lets the ones in flight end
  (`terminationGracePeriodSeconds 20`).
- **HPA**: 2 to 6 pods, target 70 % CPU of the request; scale-up at once (+2 pods per 15 s),
  scale-down after 60 s of stabilisation (no flapping).
- **Stateful workloads**: PostgreSQL and Kafka are **StatefulSets** with their own volumes and stable
  names (`postgres-0`, `kafka-0.kafka`); Kafka advertises its stable DNS name through a headless
  Service. A Job creates the topic. On a laptop they run as one instance each; the replica and
  PgBouncer of SIS #3 stay in docker-compose.
- **gRPC and L4 balancing.** A Service balances *connections*, and gRPC sends every call of a client
  over one long-lived HTTP/2 connection: a pod added by the HPA gets no traffic from clients already
  connected. The server closes each connection after 30 s (`max_connection_age`, with a grace period
  for calls in flight), so clients reconnect and spread over the pods that exist by then. An L7
  balancer (Envoy, a service mesh) would balance per call; ghz with 8 connections showed the problem:
  6 pods, 3 of them busy.

## 6. Load test and autoscaling

[`bench/k8s/loadtest.js`](bench/k8s/loadtest.js) (k6) runs outside the cluster, against the NodePort,
in an **open model** (`ramping-arrival-rate`: requests arrive at a scheduled rate whether or not
earlier ones have finished): 1 min at 300 req/s on the minimum of 2 pods, a 3-minute ramp to
3 000 req/s, 3 min at the peak, back to 300 and 2 min for the scale-down. Mix: 60 % `GetTop`,
25 % `GetPlayerStanding`, 15 % `SubmitScore`, 1 s client timeout.
[`bench/run_k8s_loadtest.py`](bench/run_k8s_loadtest.py) samples every 5 s the HPA, the CPU of every
pod (metrics-server) and the lag of both consumer groups, and joins them with k6's per-request log
into 15-second windows ([results/sis4-k8s.md](results/sis4-k8s.md)).

The test was run three times; the first two failed, and why they failed is the bottleneck analysis
of section 7.

| Run | What changed | Calls OK | API pod restarts | What happened |
|---|---|---|---|---|
| A ([before](results/sis4-k8s-before.md)) | requests 250m / limits 500m, liveness 1 s timeout, up to 1 500 k6 connections | 12 % | 3–6 per pod | collapse at ~1 300 req/s |
| B ([probes](results/sis4-k8s-probes.md)) | 500m / 1 CPU, liveness 5 s × 6, load shedding at 64 in flight | 11 % | 1–4 per pod | the same collapse |
| C ([final](results/sis4-k8s.md)) | k6 limited to 120 connections, reconnects after `UNAVAILABLE` | **91 %** | **0** | scaled 2 → 6 pods, ~1 800 req/s served |

Run C, every 30 s (all windows in the results file):

| t, s | target req/s | served req/s | p50, ms | p99, ms | errors, % | API pods | CPU of the API pods, millicores |
|---|---|---|---|---|---|---|---|
| 30 | 300 | 300 | 1.07 | 20 | 0.0 | 2 | 359 |
| 90 | 750 | 313 | 3.61 | 838 | 1.5 | 2 | 618 |
| 120 | 1 200 | 1 225 | 3.49 | 265 | 0.4 | 2 → 3 | 1 361 |
| 150 | 1 650 | 1 583 | 4.19 | 262 | 2.1 | 4 | 2 235 |
| 180 | 2 100 | 1 823 | 24.93 | 279 | 2.9 | 5 | 3 006 |
| 210 | 2 550 | 1 688 | 42.40 | 315 | 7.5 | 6 | 4 013 |
| 300 | 3 000 | 1 490 | 45.70 | 457 | 7.1 | 6 | 3 931 |
| 390 | 3 000 | 1 264 | 63.68 | 481 | 11.2 | 6 | 3 866 |
| 450 | 1 650 (ramp down) | 642 | 136.31 | 727 | 36.1 | 6 | 3 700 |
| 495 | 300 | 300 | 1.28 | 29 | 0.0 | 6 | 1 316 |
| 570 | 300 | 300 | 1.24 | 39 | 0.0 | 6 → 5 | 456 |

The window at t = 90 s is a stall of about 15 s on 2 pods early in the ramp, before any scaling; its
cause is not visible in the samples (no restart, no lag), and the next window served 1 062 req/s.

- **Autoscaling worked**: the HPA went from 2 to 6 pods in 90 s of ramp (t = 105 → 195 s), each
  step about 15–30 s after the CPU crossed the target, and began to scale down 60 s after the load
  fell. No pod was restarted.
- **Up to ~1 800 req/s** the service kept p50 under 25 ms and p99 under 330 ms with 0.4–3 % errors.
- **At the peak** the 6 pods were the limit: 1 700 served req/s, then fewer as the queue grew;
  k6 could not even send the rest (460 143 dropped iterations: all 120 connections busy).
  Errors were `DEADLINE_EXCEEDED` (6.4 % of calls: the 100 ms server budget ran out) and
  `UNAVAILABLE` (2.2 %: 80 ms Redis or Kafka timeouts while the node was saturated).
- **After the peak** p99 returned to 20–40 ms at once, and the consumers' lag stayed under 50 events
  for the whole run: the write path through Kafka never fell behind.


## 7. Bottleneck analysis

**1. Restarting busy pods (run A).** At ~1 300 req/s the two pods hit their 500m CPU limit and were
throttled (CFS quota, SIS #3). The gRPC health check runs on the same event loop, so it answered
after more than the 1 s liveness timeout; Kubernetes killed the pods (`Container api failed liveness
probe`, exit 137). Their load moved to the others, which missed their probes in turn — a cascade
that left 12 % of calls answered. The fix belongs to the probes and the limits, not to the code:
liveness only for a pod that stays silent for a minute (5 s × 6), readiness quick to take a busy pod
*out of the Service* without killing it, a limit of one full core for a one-core Python process,
and **load shedding** (`RESOURCE_EXHAUSTED` past 64 calls in flight) so that a pod refuses work
before its event loop queues it.

**2. A connection storm (run B).** With those fixes the collapse came back at the same rate, so the
cause was elsewhere. Errors were mostly instant `UNAVAILABLE`, and the pods used 2.5–3 cores while
answering almost nothing. In an open-model test k6 adds a VU whenever the ones it has are busy, and
each VU holds its own gRPC connection: as latency grew, k6 opened up to 1 500 connections, and
`max_connection_age` made them all reconnect every 30 s. The pods spent their CPU on connections, not
on requests. The check: the same 2 000 req/s of `GetTop` from **ghz over 8 connections** —
59 988 of 59 994 calls OK, p50 2 ms, p99 83 ms, 1.6 cores. Real clients (the API gateway, game
servers) keep a small pool of long-lived connections; run C limits k6 to 120 and reconnects after
`UNAVAILABLE`. On the server side, a limit on connections per pod (or an L7 proxy in front) would
protect it from such a client.

**3. API CPU, then the node (run C).** With a realistic client the bottleneck is plain and measured:

| At the peak (t = 210–390 s) | CPU, millicores | Saturated? |
|---|---|---|
| API, 6 pods | 3 750–4 060 | **yes**: 6 pods = maxReplicas, the HPA cannot add more |
| PostgreSQL | 290–800 (limit 1 000) | no |
| Kafka | 250–440 (limit 1 000) | no |
| Redis | 130–165 | no |
| Both consumers | 260–480, lag under 50 events | no |

- The **API is CPU-bound**: ~1.2 ms of CPU per request at 300 req/s (Python, gRPC and the asyncio
  loop; Redis takes a fraction of a millisecond), rising to ~2.2 ms at the peak as pods compete for
  the node. One Python process runs one event loop on one core, so a pod scales only by adding pods.
- The **node is the ceiling**: 6 pods could not reach their 1-core limit (about 0.66 core each),
  because the whole kind cluster runs in one 8-CPU Docker VM next to Kafka, PostgreSQL, Redis, the
  consumers and the control plane, on a laptop that also runs k6. At ~1 800 req/s the laptop is full.
- **Scale-up lag**: from crossing the target to 6 ready pods took ~90 s (metrics every 15 s, HPA
  every 15 s, pod start ~10–20 s), and the 0.4–3 % errors of the ramp fall into that window.

What to do about it, in order of effect: more nodes and a higher `maxReplicas` (Cluster Autoscaler —
the HPA alone cannot create CPU); cheaper requests (several worker processes per pod, or a compiled
runtime, the course's Java); a lower HPA target or a higher `minReplicas` before a known peak
(tournaments) to cover the scale-up lag; load shedding sized to the pod's real throughput
(here 64 in flight never triggered: 120 connections over 6 pods is 20 per pod), so overload
becomes fast `RESOURCE_EXHAUSTED` instead of budget timeouts.

## 8. Every local measurement

[`bench/run_sis4_benchmark.py`](bench/run_sis4_benchmark.py) against the docker-compose stack:
3 runs per variant, medians, p99 range over the runs; full table in
[results/sis4-bench.md](results/sis4-bench.md).

| Step | Variant | p50, ms | p95, ms | p99, ms | per second | Note |
|---|---|---|---|---|---|---|
| 1. Write path | SIS #3: Redis + PostgreSQL in the request | 5.61 | 11.72 | 14.68 | 2 342 | |
| | SIS #4: claim + Kafka `acks=all` | 3.28 | 10.83 | 16.92 | 2 885 | PostgreSQL off the request path |
| 2. PostgreSQL writer | one statement per match, 16 concurrent | 2.59 | 4.64 | 8.76 | 5 316 matches | 718 B WAL per match |
| | one statement per batch of 500, one consumer | 30.21 | 47.78 | 88.65 | 14 456 matches | latency of a whole batch; 681 B WAL per match |
| 3. GetTop, 64 readers | no cache | 53.91 | 64.88 | 90.32 | 1 158 | 778 name queries/s |
| | Top-100 1 s + names 60 s | < 0.01 | < 0.01 | 0.003 | 396 343 | 30 loads in 30 s |
| 4. PostgreSQL hangs | GetTop, unprotected | 83.39 | 97.03 | 107.98 | 745 | 97 % answered in the budget |
| | GetMatchHistory, unprotected | 81.17 | 86.53 | 92.75 | 772 | every call failed after the timeout |
| | GetTop, breaker + bulkhead | 29.80 | 120.12 | 145.93 | 1 675 | 92 % answered; trial calls every 5 s |
| | GetMatchHistory, breaker + bulkhead | 0.01 | 0.01 | 0.01 | 157 903 | refused at once |
| 5. Writer outage | SubmitScore, PostgreSQL writer stopped | 1.91 | 3.13 | 5.87 | 6 580 | backlog 20 000 caught up in 2.7 s |

The write path is measured from a client process against the compose stack, the other steps call
the service in-process with real Redis, PostgreSQL and Kafka. Other applications ran on the laptop;
as in SIS #3 the comparisons are between variants run back to back.

## 9. Code changes in SIS #4

```
src/leaderboard/
  idempotency.py     IdempotencyGuard: the Lua script now only claims the match_id
  scorelog.py        KafkaScoreLog: idempotent producer, acks=all, linger_ms=0 (measured)
  events.py          the event on the topic: key game:user, versioned JSON
  consumer.py        ProjectionConsumer: batches, at-least-once, backoff, poison messages, lag
  projections.py     RedisProjection (ZADD GT pipeline), PostgresProjection (batched SQL)
  scoring.py         ScoreCalculator: one composite per window, shared by both projections
  cache.py           TtlCache (single-flight), CachedPlayerDirectory
  resilience.py      RateLimiter, CircuitBreaker (with call timeout), Bulkhead, full-jitter backoff
  protected.py       names degrade, history fails fast
  ports.py           the interfaces the core depends on
  service.py         submit = claim + publish; GetTop through the cache; rate limit
  wiring.py          API process vs consumer processes
  transport/         RESOURCE_EXHAUSTED / 429 / 503, gRPC health service, load shedding,
                     max_connection_age, /healthz /readyz /metrics
deploy/k8s/          kind cluster, Deployments, StatefulSets, HPA, PDB, ConfigMap, Secret
bench/               run_sis4_benchmark.py, run_k8s_loadtest.py, k8s/loadtest.js (k6)
tests/               test_cache, test_resilience, test_consumer, async write tests, load shedding
```

Tests: 91 unit and contract tests (Kafka replaced by an in-memory log that applies both projections,
`make test`) and 6 against a real PostgreSQL (`make test-pg`), including a batch with duplicates.

## 10. Running

```bash
make install && make test           # unit and contract tests
make up                             # docker-compose: Kafka, both consumers, Redis, PostgreSQL, API
make bench-sis4                     # the local before/after measurements (~5 min)
make down
```

Kubernetes (Docker with 8 GB of memory, kind, kubectl, k6):

```bash
make k8s-cluster                    # kind cluster + metrics-server
make k8s-up                         # build the image, load it into kind, apply deploy/k8s
make k8s-loadtest                   # k6 ramp 300 -> 3 000 req/s, HPA and CPU sampled (~11 min)
make k8s-down
```

## 11. Limitations and next steps

- One Kafka broker and one PostgreSQL in the cluster; production needs 3 brokers
  (`min.insync.replicas = 2`) and the replicas and PgBouncer of SIS #3 (an operator such as
  CloudNativePG), plus Patroni-style failover.
- The consumers scale by hand; their natural autoscaling signal is consumer lag, not CPU (KEDA's
  Kafka scaler), capped by the 8 partitions.
- The whole cluster runs on one laptop: the absolute capacity (~1 800 req/s) is the laptop's;
  the method, the failure modes and the ratios between variants are what carries over.
- `GetPlayerStanding` is not cached (SIS #1 planned 2 s); it was the request most often hit by
  timeouts at the peak (18 % of its calls against 2 % for `GetTop`).
- A rate limit per process lets a game send N times the rate through N pods; a cluster-wide limit
  would need a shared counter in Redis.
