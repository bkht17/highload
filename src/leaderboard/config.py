"""Runtime settings, read once from environment variables."""

import os
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta


@dataclass(frozen=True, slots=True)
class Settings:
    redis_url: str = "redis://localhost:6379/0"
    grpc_port: int = 50051
    http_port: int = 8000
    # Server-side budget for one request: twice the SIS #1 target of p99 < 50 ms in the service.
    # Past it the answer cannot fit the 200 ms end-to-end budget anyway. A client deadline can
    # only make it shorter.
    request_timeout: float = 0.1
    # Socket timeout for every Redis command (and for waiting for a pooled connection), so a
    # stuck Redis cannot hang a request. A ZSET command takes well under 1 ms, but in asyncio the
    # timeout also counts event-loop lag, and a Redis fork for an RDB snapshot pauses it too:
    # 50 ms once failed a whole burst of healthy requests. 80 ms still ends before the request
    # budget, so a dead Redis is reported as UNAVAILABLE rather than as a generic timeout.
    redis_timeout: float = 0.08
    redis_max_connections: int = 50
    # Writes go to the primary, reads to the replica; both through PgBouncer. Without a replica
    # URL the service reads from the primary.
    database_url: str = "postgresql://leaderboard:leaderboard@localhost:6442/leaderboard"
    database_replica_url: str | None = None
    # Same reasoning as the Redis timeout: a query of this workload takes about a millisecond,
    # and 80 ms still ends inside the 100 ms request budget.
    database_timeout: float = 0.08
    # Connections per pool and process. PgBouncer multiplexes all processes onto its own,
    # smaller pool of server connections.
    database_pool_size: int = 20
    idempotency_ttl: timedelta = timedelta(days=1)
    game_epoch: datetime = datetime(2026, 1, 1, tzinfo=UTC)

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> "Settings":
        defaults = cls()
        return cls(
            redis_url=env.get("REDIS_URL", defaults.redis_url),
            grpc_port=int(env.get("GRPC_PORT", defaults.grpc_port)),
            http_port=int(env.get("HTTP_PORT", defaults.http_port)),
            request_timeout=float(env.get("REQUEST_TIMEOUT_SECONDS", defaults.request_timeout)),
            redis_timeout=float(env.get("REDIS_TIMEOUT_SECONDS", defaults.redis_timeout)),
            redis_max_connections=int(
                env.get("REDIS_MAX_CONNECTIONS", defaults.redis_max_connections)
            ),
            database_url=env.get("DATABASE_URL", defaults.database_url),
            database_replica_url=env.get("DATABASE_REPLICA_URL", defaults.database_replica_url),
            database_timeout=float(env.get("DATABASE_TIMEOUT_SECONDS", defaults.database_timeout)),
            database_pool_size=int(env.get("DATABASE_POOL_SIZE", defaults.database_pool_size)),
            idempotency_ttl=timedelta(
                seconds=int(
                    env.get("IDEMPOTENCY_TTL_SECONDS", defaults.idempotency_ttl.total_seconds())
                )
            ),
            game_epoch=datetime.fromisoformat(
                env.get("GAME_EPOCH", defaults.game_epoch.isoformat())
            ),
        )
