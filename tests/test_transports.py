"""Contract tests: the same scenarios run against the gRPC and the REST transport."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, nullcontext
from datetime import timedelta

import grpc
import httpx
import pytest

from leaderboard.clients.base import LeaderboardClient
from leaderboard.clients.grpc_client import GrpcLeaderboardClient
from leaderboard.clients.rest_client import RestLeaderboardClient
from leaderboard.clients.retry import RetryPolicy
from leaderboard.domain import (
    IdempotencyConflictError,
    InvalidRequestError,
    PlayerNotRankedError,
    TopPage,
    Window,
)
from leaderboard.service import DEFAULT_HISTORY_SIZE, DEFAULT_NEIGHBORS, LeaderboardService
from leaderboard.transport.grpc_server import LeaderboardServicer
from leaderboard.transport.rest_app import create_app
from leaderboard.v1 import leaderboard_pb2 as pb
from leaderboard.v1 import leaderboard_pb2_grpc as pb_grpc
from tests.conftest import NOW, submission

FAST_RETRIES = RetryPolicy(
    max_attempts=3, attempt_timeout=1.0, total_timeout=5.0, base_delay=0.001, max_delay=0.002
)


class SlowService(LeaderboardService):
    """A service whose storage is too slow to answer within the budget."""

    def __init__(self) -> None:  # no storage is needed, so the parent __init__ is skipped
        self.calls = 0

    async def top(self, game_id: str, window: Window, limit: int, offset: int) -> TopPage:
        self.calls += 1
        await asyncio.sleep(1)  # cancelled by the server budget long before it ends
        return TopPage(period="never", entries=[])


@asynccontextmanager
async def serve_grpc(
    service: LeaderboardService, request_timeout: float, max_inflight: int = 64
) -> AsyncIterator[str]:
    """Starts a gRPC server on a free port and yields its address."""
    server = grpc.aio.server()
    servicer = LeaderboardServicer(service, request_timeout, max_inflight)
    pb_grpc.add_LeaderboardServiceServicer_to_server(servicer, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    yield f"127.0.0.1:{port}"
    await server.stop(None)


@asynccontextmanager
async def open_grpc_client(
    service: LeaderboardService, request_timeout: float
) -> AsyncIterator[GrpcLeaderboardClient]:
    async with serve_grpc(service, request_timeout) as target:
        client = GrpcLeaderboardClient(target, retry_policy=FAST_RETRIES)
        yield client
        await client.close()


@asynccontextmanager
async def open_rest_client(
    service: LeaderboardService, request_timeout: float
) -> AsyncIterator[RestLeaderboardClient]:
    app = create_app(lambda: nullcontext(service), request_timeout)
    async with app.router.lifespan_context(app):
        client = RestLeaderboardClient(
            "http://test", retry_policy=FAST_RETRIES, transport=httpx.ASGITransport(app=app)
        )
        yield client
        await client.close()


CLIENT_FACTORIES = {"grpc": open_grpc_client, "rest": open_rest_client}


@pytest.fixture(params=sorted(CLIENT_FACTORIES))
async def client(
    request: pytest.FixtureRequest, service: LeaderboardService
) -> AsyncIterator[LeaderboardClient]:
    async with CLIENT_FACTORIES[request.param](service, request_timeout=0.5) as opened:
        yield opened


async def test_submit_then_read_top_and_standing(client: LeaderboardClient) -> None:
    await client.submit_score(submission(match_id="a", user_id=1, score=300))
    await client.submit_score(submission(match_id="b", user_id=2, score=200))

    page = await client.top("arena", Window.DAILY, limit=10, offset=0)
    standing = await client.standing("arena", Window.DAILY, user_id=2, around=1)

    assert [(entry.rank, entry.user_id, entry.score) for entry in page.entries] == [
        (1, 1, 300),
        (2, 2, 200),
    ]
    assert standing.player.rank == 2
    assert [entry.user_id for entry in standing.neighbors] == [1]


async def test_retried_submission_is_acknowledged_as_replay(client: LeaderboardClient) -> None:
    first = await client.submit_score(submission(match_id="m-1"))
    retry = await client.submit_score(submission(match_id="m-1"))

    assert (first.replayed, retry.replayed) == (False, True)


async def test_errors_map_to_the_same_domain_exceptions(client: LeaderboardClient) -> None:
    await client.submit_score(submission(match_id="m-1", score=10))

    with pytest.raises(IdempotencyConflictError):
        await client.submit_score(submission(match_id="m-1", score=99))
    with pytest.raises(PlayerNotRankedError):
        await client.standing("arena", Window.DAILY, user_id=404, around=5)
    with pytest.raises(InvalidRequestError):
        await client.top("arena", Window.DAILY, limit=500, offset=0)


async def test_history_and_names_reach_the_client(client: LeaderboardClient) -> None:
    earlier = NOW - timedelta(hours=1)
    await client.submit_score(submission(match_id="a", user_id=1, score=300, played_at=earlier))
    await client.submit_score(submission(match_id="b", user_id=1, score=200))

    matches = await client.history("arena", user_id=1, limit=10)
    page = await client.top("arena", Window.DAILY, limit=10, offset=0)

    assert [(match.match_id, match.score, match.played_at) for match in matches] == [
        ("b", 200, NOW),
        ("a", 300, earlier),
    ]
    assert [entry.username for entry in page.entries] == ["alice"]


async def test_grpc_history_without_limit_gets_the_default_page(
    service: LeaderboardService,
) -> None:
    for minute in range(DEFAULT_HISTORY_SIZE + 5):
        played_at = NOW - timedelta(minutes=minute)
        await service.submit_score(submission(match_id=f"m-{minute}", played_at=played_at))

    async with (
        serve_grpc(service, request_timeout=0.5) as target,
        grpc.aio.insecure_channel(target) as channel,
    ):
        stub = pb_grpc.LeaderboardServiceStub(channel)
        reply = await stub.GetMatchHistory(pb.GetMatchHistoryRequest(game_id="arena", user_id=1))

    assert len(reply.matches) == DEFAULT_HISTORY_SIZE


async def test_grpc_fields_left_unset_get_the_same_defaults_as_rest(
    service: LeaderboardService,
) -> None:
    for user_id in range(1, 21):
        await service.submit_score(
            submission(match_id=f"m-{user_id}", user_id=user_id, score=user_id * 10)
        )

    async with (
        serve_grpc(service, request_timeout=0.5) as target,
        grpc.aio.insecure_channel(target) as channel,
    ):
        stub = pb_grpc.LeaderboardServiceStub(channel)
        top = await stub.GetTop(pb.GetTopRequest(game_id="arena", window=pb.WINDOW_DAILY))
        standing = await stub.GetPlayerStanding(
            pb.GetPlayerStandingRequest(game_id="arena", window=pb.WINDOW_DAILY, user_id=10)
        )
        with pytest.raises(grpc.aio.AioRpcError) as raised:
            await stub.GetTop(pb.GetTopRequest(game_id="arena", window=pb.WINDOW_DAILY, limit=0))

    assert len(top.entries) == 20
    assert len(standing.neighbors) == 2 * DEFAULT_NEIGHBORS
    assert raised.value.code() == grpc.StatusCode.INVALID_ARGUMENT


async def test_rest_idempotency_key_header_must_match_the_body(
    service: LeaderboardService,
) -> None:
    app = create_app(lambda: nullcontext(service), request_timeout=0.5)
    body = {"match_id": "m-1", "user_id": 1, "score": 10, "played_at": NOW.isoformat()}
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http,
    ):
        mismatch = await http.post(
            "/v1/games/arena/scores", json=body, headers={"Idempotency-Key": "m-2"}
        )
        without_header = await http.post("/v1/games/arena/scores", json=body)

    assert mismatch.status_code == 400
    assert without_header.status_code == 202


async def test_grpc_server_enforces_its_budget_and_the_client_retries() -> None:
    slow_service = SlowService()
    async with open_grpc_client(slow_service, request_timeout=0.05) as client:
        with pytest.raises(grpc.aio.AioRpcError) as raised:
            await client.top("arena", Window.DAILY, limit=10, offset=0)

    assert raised.value.code() == grpc.StatusCode.DEADLINE_EXCEEDED
    assert slow_service.calls == FAST_RETRIES.max_attempts


async def test_rest_server_enforces_its_budget_and_the_client_retries() -> None:
    slow_service = SlowService()
    async with open_rest_client(slow_service, request_timeout=0.05) as client:
        with pytest.raises(httpx.HTTPStatusError) as raised:
            await client.top("arena", Window.DAILY, limit=10, offset=0)

    assert raised.value.response.status_code == 504
    assert slow_service.calls == FAST_RETRIES.max_attempts


async def test_grpc_server_sheds_calls_beyond_its_inflight_limit() -> None:
    slow_service = SlowService()
    async with serve_grpc(slow_service, request_timeout=0.3, max_inflight=1) as target:
        channel = grpc.aio.insecure_channel(target)
        stub = pb_grpc.LeaderboardServiceStub(channel)
        request = pb.GetTopRequest(game_id="arena", window=pb.WINDOW_DAILY)
        first = asyncio.ensure_future(stub.GetTop(request))
        await asyncio.sleep(0.05)  # the first call now holds the only slot
        with pytest.raises(grpc.aio.AioRpcError) as raised:
            await stub.GetTop(request)
        with pytest.raises(grpc.aio.AioRpcError):
            await first  # ends with the budget
        await channel.close()

    assert raised.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
    assert slow_service.calls == 1
