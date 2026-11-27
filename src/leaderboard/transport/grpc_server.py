"""gRPC transport: maps RPCs onto LeaderboardService and enforces per-request deadlines."""

import asyncio
import logging
import signal
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import grpc

from leaderboard.config import Settings
from leaderboard.domain import LeaderboardError
from leaderboard.service import (
    DEFAULT_HISTORY_SIZE,
    DEFAULT_NEIGHBORS,
    DEFAULT_PAGE_SIZE,
    LeaderboardService,
)
from leaderboard.transport.grpc_mapping import (
    STATUS_BY_ERROR,
    history_to_proto,
    standing_to_proto,
    submission_from_proto,
    top_page_to_proto,
    window_from_proto,
)
from leaderboard.v1 import leaderboard_pb2 as pb
from leaderboard.v1 import leaderboard_pb2_grpc as pb_grpc
from leaderboard.wiring import STORAGE_ERRORS, open_service

logger = logging.getLogger(__name__)
SHUTDOWN_GRACE_SECONDS = 5


class LeaderboardServicer(pb_grpc.LeaderboardServiceServicer):
    def __init__(self, service: LeaderboardService, request_timeout: float) -> None:
        self._service = service
        self._request_timeout = request_timeout

    async def SubmitScore(  # noqa: N802 - method names come from the .proto contract
        self, request: pb.SubmitScoreRequest, context: grpc.aio.ServicerContext
    ) -> pb.SubmitScoreResponse:
        async with self._guard(context):
            result = await self._service.submit_score(submission_from_proto(request))
        return pb.SubmitScoreResponse(replayed=result.replayed)

    async def GetTop(  # noqa: N802
        self, request: pb.GetTopRequest, context: grpc.aio.ServicerContext
    ) -> pb.GetTopResponse:
        async with self._guard(context):
            limit = request.limit if request.HasField("limit") else DEFAULT_PAGE_SIZE
            page = await self._service.top(
                request.game_id, window_from_proto(request.window), limit, request.offset
            )
        return top_page_to_proto(page)

    async def GetPlayerStanding(  # noqa: N802
        self, request: pb.GetPlayerStandingRequest, context: grpc.aio.ServicerContext
    ) -> pb.GetPlayerStandingResponse:
        async with self._guard(context):
            around = request.around if request.HasField("around") else DEFAULT_NEIGHBORS
            standing = await self._service.standing(
                request.game_id, window_from_proto(request.window), request.user_id, around
            )
        return standing_to_proto(standing)

    async def GetMatchHistory(  # noqa: N802
        self, request: pb.GetMatchHistoryRequest, context: grpc.aio.ServicerContext
    ) -> pb.GetMatchHistoryResponse:
        async with self._guard(context):
            limit = request.limit if request.HasField("limit") else DEFAULT_HISTORY_SIZE
            matches = await self._service.history(request.game_id, request.user_id, limit)
        return history_to_proto(matches)

    @asynccontextmanager
    async def _guard(self, context: grpc.aio.ServicerContext) -> AsyncIterator[None]:
        """Applies the time budget and turns domain/storage errors into gRPC status codes."""
        try:
            async with asyncio.timeout(self._budget(context)):
                yield
        except TimeoutError:
            await context.abort(grpc.StatusCode.DEADLINE_EXCEEDED, "request budget exhausted")
        except LeaderboardError as error:
            await context.abort(STATUS_BY_ERROR[type(error)], str(error))
        except STORAGE_ERRORS:
            logger.exception("storage error")
            await context.abort(grpc.StatusCode.UNAVAILABLE, "storage is temporarily unavailable")

    def _budget(self, context: grpc.aio.ServicerContext) -> float:
        """The server never works longer than the client is willing to wait."""
        client_remaining = context.time_remaining()
        if client_remaining is None:
            return self._request_timeout
        return min(client_remaining, self._request_timeout)


async def serve(settings: Settings) -> None:
    async with open_service(settings) as service:
        server = grpc.aio.server()
        servicer = LeaderboardServicer(service, settings.request_timeout)
        pb_grpc.add_LeaderboardServiceServicer_to_server(servicer, server)
        server.add_insecure_port(f"[::]:{settings.grpc_port}")
        await server.start()
        logger.info("gRPC server listening on port %s", settings.grpc_port)

        await _wait_for_shutdown_signal()
        await server.stop(SHUTDOWN_GRACE_SECONDS)


async def _wait_for_shutdown_signal() -> None:
    stop_requested = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signal_number in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(signal_number, stop_requested.set)
    await stop_requested.wait()


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    asyncio.run(serve(Settings.from_env()))


if __name__ == "__main__":
    main()
