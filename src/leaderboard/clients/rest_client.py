"""REST/JSON client with per-attempt timeouts and retries on transient failures."""

from functools import partial
from typing import Any

import httpx

from leaderboard.clients.retry import Retrier, RetryPolicy
from leaderboard.domain import (
    DependencyUnavailableError,
    IdempotencyConflictError,
    InvalidRequestError,
    LeaderboardError,
    MatchRecord,
    PlayerNotRankedError,
    PlayerStanding,
    RateLimitedError,
    ScoreSubmission,
    SubmitResult,
    TopPage,
    Window,
)
from leaderboard.transport.rest_schemas import (
    HistoryReply,
    StandingReply,
    SubmitScoreBody,
    SubmitScoreReply,
    TopReply,
)

DEFAULT_POOL_SIZE = 64
# 429 is the rate limiter's answer: worth a retry after a backoff pause.
RETRYABLE_STATUSES = frozenset({429, 502, 503, 504})
ERROR_BY_STATUS: dict[int, type[LeaderboardError]] = {
    400: InvalidRequestError,
    404: PlayerNotRankedError,
    409: IdempotencyConflictError,
    429: RateLimitedError,
    503: DependencyUnavailableError,
}


def is_retryable_http_error(error: Exception) -> bool:
    if isinstance(error, httpx.TransportError):  # connection refused/reset, timeouts
        return True
    return (
        isinstance(error, httpx.HTTPStatusError)
        and error.response.status_code in RETRYABLE_STATUSES
    )


class RestLeaderboardClient:
    def __init__(
        self,
        base_url: str,
        retry_policy: RetryPolicy | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        pool_size: int = DEFAULT_POOL_SIZE,
    ) -> None:
        # HTTP/1.1 carries one request per connection at a time, so the pool must keep as many
        # connections alive as there are concurrent requests; otherwise the extra ones are
        # closed after use and every request pays for a new TCP handshake.
        limits = httpx.Limits(max_connections=pool_size, max_keepalive_connections=pool_size)
        self._http = httpx.AsyncClient(base_url=base_url, transport=transport, limits=limits)
        self._retrier = Retrier(retry_policy or RetryPolicy(), is_retryable_http_error)

    async def submit_score(self, submission: ScoreSubmission) -> SubmitResult:
        body = SubmitScoreBody(
            match_id=submission.match_id,
            user_id=submission.user_id,
            score=submission.score,
            played_at=submission.played_at,
        )
        response = await self._send(
            "POST",
            f"/v1/games/{submission.game_id}/scores",
            content=body.model_dump_json(),
            headers={"Idempotency-Key": submission.match_id, "Content-Type": "application/json"},
        )
        return SubmitResult(
            replayed=SubmitScoreReply.model_validate_json(response.content).replayed
        )

    async def top(self, game_id: str, window: Window, limit: int, offset: int) -> TopPage:
        response = await self._send(
            "GET",
            f"/v1/games/{game_id}/leaderboards/{window.value}",
            params={"limit": limit, "offset": offset},
        )
        return TopReply.model_validate_json(response.content).to_domain()

    async def standing(
        self, game_id: str, window: Window, user_id: int, around: int
    ) -> PlayerStanding:
        response = await self._send(
            "GET",
            f"/v1/games/{game_id}/leaderboards/{window.value}/players/{user_id}",
            params={"around": around},
        )
        return StandingReply.model_validate_json(response.content).to_domain()

    async def history(self, game_id: str, user_id: int, limit: int) -> list[MatchRecord]:
        response = await self._send(
            "GET", f"/v1/games/{game_id}/players/{user_id}/matches", params={"limit": limit}
        )
        return HistoryReply.model_validate_json(response.content).to_domain()

    async def close(self) -> None:
        await self._http.aclose()

    async def _send(self, method: str, url: str, **options: Any) -> httpx.Response:
        try:
            return await self._retrier.run(partial(self._attempt, method, url, **options))
        except httpx.HTTPStatusError as error:
            domain_error = ERROR_BY_STATUS.get(error.response.status_code)
            if domain_error is None:
                raise
            raise domain_error(error.response.json().get("detail", "")) from error

    async def _attempt(
        self, method: str, url: str, timeout: float, **options: Any
    ) -> httpx.Response:
        """The timeout stays on the client: unlike a gRPC deadline, the server never sees it."""
        response = await self._http.request(method, url, timeout=timeout, **options)
        response.raise_for_status()
        return response
