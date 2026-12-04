"""gRPC transport: maps RPCs onto LeaderboardService and enforces per-request deadlines."""

import asyncio
import logging
import signal
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import grpc
from grpc_health.v1 import health, health_pb2, health_pb2_grpc
from prometheus_client import start_http_server

from leaderboard.config import Settings
from leaderboard.domain import LeaderboardError, OverloadedError
from leaderboard.resilience import Bulkhead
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
    def __init__(
        self, service: LeaderboardService, request_timeout: float, max_inflight: int
    ) -> None:
        self._service = service
        self._request_timeout = request_timeout
        # Load shedding: past `max_inflight` concurrent calls the next one is refused at once
        # (RESOURCE_EXHAUSTED, retried by clients with backoff) instead of queueing on the event
        # loop. A queue there delays every call, the health checks included, until Kubernetes
        # takes a busy pod for a dead one and restarts it. The health service is not counted.
        self._admission = Bulkhead("grpc-server", max_inflight, refusal=OverloadedError)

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
            async with self._admission.slot(), asyncio.timeout(self._budget(context)):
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
        server = grpc.aio.server(options=_server_options(settings))
        servicer = LeaderboardServicer(
            service, settings.request_timeout, settings.max_inflight_requests
        )
        pb_grpc.add_LeaderboardServiceServicer_to_server(servicer, server)
        # The standard gRPC health service: Kubernetes probes it natively (grpc probes).
        health_servicer = health.aio.HealthServicer()
        health_pb2_grpc.add_HealthServicer_to_server(health_servicer, server)
        server.add_insecure_port(f"[::]:{settings.grpc_port}")
        await server.start()
        await health_servicer.set(health.OVERALL_HEALTH, health_pb2.HealthCheckResponse.SERVING)
        logger.info("gRPC server listening on port %s", settings.grpc_port)

        await _wait_for_shutdown_signal()
        # Graceful shutdown: report NOT_SERVING first, so the readiness probe takes the pod out
        # of the Service while it still answers; then stop taking calls and let the ones in
        # flight finish within the grace period.
        await health_servicer.set(health.OVERALL_HEALTH, health_pb2.HealthCheckResponse.NOT_SERVING)
        await asyncio.sleep(settings.shutdown_drain_seconds)
        await server.stop(SHUTDOWN_GRACE_SECONDS)


def _server_options(settings: Settings) -> list[tuple[str, int]]:
    """gRPC keeps one HTTP/2 connection per client and sends every call over it, while a
    Kubernetes Service balances connections, not calls: a pod added by the autoscaler would get
    no traffic from clients that are already connected. Closing each connection after
    max_connection_age (with a grace period for the calls in flight) makes clients reconnect
    and spread over the pods that exist by then. An L7 balancer (Envoy, a service mesh) would
    balance per call instead."""
    age_ms = int(settings.grpc_max_connection_age * 1000)
    return [
        ("grpc.max_connection_age_ms", age_ms),
        ("grpc.max_connection_age_grace_ms", SHUTDOWN_GRACE_SECONDS * 1000),
    ]


async def _wait_for_shutdown_signal() -> None:
    stop_requested = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signal_number in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(signal_number, stop_requested.set)
    await stop_requested.wait()


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    settings = Settings.from_env()
    start_http_server(settings.metrics_port)
    asyncio.run(serve(settings))


if __name__ == "__main__":
    main()
