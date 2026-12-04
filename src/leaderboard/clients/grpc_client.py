"""gRPC client with per-attempt deadlines and retries on transient status codes."""

from collections.abc import Awaitable, Callable

import grpc
from google.protobuf.message import Message

from leaderboard.clients.retry import Retrier, RetryPolicy
from leaderboard.domain import (
    MatchRecord,
    PlayerStanding,
    ScoreSubmission,
    SubmitResult,
    TopPage,
    Window,
)
from leaderboard.transport.grpc_mapping import (
    ERROR_BY_STATUS,
    WINDOW_TO_PROTO,
    history_from_proto,
    standing_from_proto,
    submission_to_proto,
    top_page_from_proto,
)
from leaderboard.v1 import leaderboard_pb2 as pb
from leaderboard.v1 import leaderboard_pb2_grpc as pb_grpc

# RESOURCE_EXHAUSTED is the rate limiter's answer: worth a retry after a backoff pause.
RETRYABLE_CODES = frozenset(
    {
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.DEADLINE_EXCEEDED,
        grpc.StatusCode.RESOURCE_EXHAUSTED,
    }
)


def is_retryable_rpc_error(error: Exception) -> bool:
    return isinstance(error, grpc.aio.AioRpcError) and error.code() in RETRYABLE_CODES


class GrpcLeaderboardClient:
    def __init__(self, target: str, retry_policy: RetryPolicy | None = None) -> None:
        # One channel = one HTTP/2 connection; all concurrent calls are multiplexed over it.
        self._channel = grpc.aio.insecure_channel(target)
        self._stub = pb_grpc.LeaderboardServiceStub(self._channel)
        self._retrier = Retrier(retry_policy or RetryPolicy(), is_retryable_rpc_error)

    async def submit_score(self, submission: ScoreSubmission) -> SubmitResult:
        request = submission_to_proto(submission)
        response = await self._call(self._stub.SubmitScore, request)
        return SubmitResult(replayed=response.replayed)

    async def top(self, game_id: str, window: Window, limit: int, offset: int) -> TopPage:
        request = pb.GetTopRequest(
            game_id=game_id, window=WINDOW_TO_PROTO[window], limit=limit, offset=offset
        )
        return top_page_from_proto(await self._call(self._stub.GetTop, request))

    async def standing(
        self, game_id: str, window: Window, user_id: int, around: int
    ) -> PlayerStanding:
        request = pb.GetPlayerStandingRequest(
            game_id=game_id, window=WINDOW_TO_PROTO[window], user_id=user_id, around=around
        )
        return standing_from_proto(await self._call(self._stub.GetPlayerStanding, request))

    async def history(self, game_id: str, user_id: int, limit: int) -> list[MatchRecord]:
        request = pb.GetMatchHistoryRequest(game_id=game_id, user_id=user_id, limit=limit)
        return history_from_proto(await self._call(self._stub.GetMatchHistory, request))

    async def close(self) -> None:
        await self._channel.close()

    async def _call[TResponse](
        self, method: Callable[..., Awaitable[TResponse]], request: Message
    ) -> TResponse:
        """Each attempt carries its own deadline, which the server sees and respects.

        Domain errors are re-raised as such.
        """
        try:
            return await self._retrier.run(lambda timeout: method(request, timeout=timeout))
        except grpc.aio.AioRpcError as error:
            domain_error = ERROR_BY_STATUS.get(error.code())
            if domain_error is None:
                raise
            raise domain_error(error.details()) from error
