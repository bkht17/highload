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
    # Server-side budget for one request; a client deadline can only make it shorter.
    request_timeout: float = 0.5
    # Socket timeout for every Redis command, so a stuck Redis cannot hang a request.
    redis_timeout: float = 0.2
    redis_max_connections: int = 50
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
            idempotency_ttl=timedelta(
                seconds=int(
                    env.get("IDEMPOTENCY_TTL_SECONDS", defaults.idempotency_ttl.total_seconds())
                )
            ),
            game_epoch=datetime.fromisoformat(
                env.get("GAME_EPOCH", defaults.game_epoch.isoformat())
            ),
        )
