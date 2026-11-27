"""REST/JSON baseline over HTTP/1.1, built on the same LeaderboardService as the gRPC server.

It exists to measure gRPC against: same logic, same storage, only the protocol differs.
"""

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import UTC
from typing import Annotated

import uvicorn
from fastapi import APIRouter, Depends, FastAPI, Header, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from leaderboard.config import Settings
from leaderboard.domain import (
    IdempotencyConflictError,
    InvalidRequestError,
    LeaderboardError,
    PlayerNotRankedError,
    ScoreSubmission,
    Window,
)
from leaderboard.service import (
    DEFAULT_HISTORY_SIZE,
    DEFAULT_NEIGHBORS,
    DEFAULT_PAGE_SIZE,
    LeaderboardService,
)
from leaderboard.transport.rest_schemas import (
    HistoryReply,
    StandingReply,
    SubmitScoreBody,
    SubmitScoreReply,
    TopReply,
)
from leaderboard.wiring import STORAGE_ERRORS, open_service

logger = logging.getLogger(__name__)

type ServiceProvider = Callable[[], AbstractAsyncContextManager[LeaderboardService]]

STATUS_BY_ERROR: dict[type[LeaderboardError], int] = {
    InvalidRequestError: status.HTTP_400_BAD_REQUEST,
    IdempotencyConflictError: status.HTTP_409_CONFLICT,
    PlayerNotRankedError: status.HTTP_404_NOT_FOUND,
}

router = APIRouter(prefix="/v1/games/{game_id}")


def get_service(request: Request) -> LeaderboardService:
    return request.app.state.service


async def within_budget[T](request: Request, operation: Awaitable[T]) -> T:
    """Server-side timeout: a request never holds a worker longer than the configured budget."""
    async with asyncio.timeout(request.app.state.request_timeout):
        return await operation


@router.post("/scores", status_code=status.HTTP_202_ACCEPTED)
async def submit_score(
    game_id: str,
    body: SubmitScoreBody,
    request: Request,
    service: Annotated[LeaderboardService, Depends(get_service)],
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> SubmitScoreReply:
    """The match_id is the idempotency key, as in gRPC. The SIS #1 contract also repeats it in
    the standard Idempotency-Key header; when the header is sent, it must name the same match."""
    if idempotency_key is not None and idempotency_key != body.match_id:
        raise InvalidRequestError("Idempotency-Key must be equal to match_id")
    submission = ScoreSubmission(
        game_id=game_id,
        match_id=body.match_id,
        user_id=body.user_id,
        score=body.score,
        played_at=body.played_at.astimezone(UTC),
    )
    result = await within_budget(request, service.submit_score(submission))
    return SubmitScoreReply(replayed=result.replayed)


@router.get("/leaderboards/{window}")
async def get_top(
    game_id: str,
    window: Window,
    request: Request,
    service: Annotated[LeaderboardService, Depends(get_service)],
    limit: int = DEFAULT_PAGE_SIZE,
    offset: int = 0,
) -> TopReply:
    page = await within_budget(request, service.top(game_id, window, limit, offset))
    return TopReply.from_domain(page)


@router.get("/leaderboards/{window}/players/{user_id}")
async def get_player_standing(
    game_id: str,
    window: Window,
    user_id: int,
    request: Request,
    service: Annotated[LeaderboardService, Depends(get_service)],
    around: int = DEFAULT_NEIGHBORS,
) -> StandingReply:
    standing = await within_budget(request, service.standing(game_id, window, user_id, around))
    return StandingReply.from_domain(standing)


@router.get("/players/{user_id}/matches")
async def get_match_history(
    game_id: str,
    user_id: int,
    request: Request,
    service: Annotated[LeaderboardService, Depends(get_service)],
    limit: int = DEFAULT_HISTORY_SIZE,
) -> HistoryReply:
    matches = await within_budget(request, service.history(game_id, user_id, limit))
    return HistoryReply.from_domain(matches)


async def handle_domain_error(_: Request, error: Exception) -> JSONResponse:
    code = STATUS_BY_ERROR.get(type(error), status.HTTP_400_BAD_REQUEST)
    return JSONResponse(status_code=code, content={"detail": str(error)})


async def handle_validation_error(_: Request, error: Exception) -> JSONResponse:
    return JSONResponse(status_code=status.HTTP_400_BAD_REQUEST, content={"detail": str(error)})


async def handle_timeout(_: Request, __: Exception) -> JSONResponse:
    return JSONResponse(
        status_code=status.HTTP_504_GATEWAY_TIMEOUT, content={"detail": "request budget exhausted"}
    )


async def handle_storage_error(_: Request, error: Exception) -> JSONResponse:
    logger.error("storage error", exc_info=error)
    return JSONResponse(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        content={"detail": "storage is temporarily unavailable"},
    )


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    async with app.state.service_provider() as service:
        app.state.service = service
        yield


def create_app(service_provider: ServiceProvider, request_timeout: float) -> FastAPI:
    app = FastAPI(title="Leaderboard REST baseline", lifespan=lifespan)
    app.state.service_provider = service_provider
    app.state.request_timeout = request_timeout
    app.include_router(router)
    app.add_exception_handler(LeaderboardError, handle_domain_error)
    app.add_exception_handler(RequestValidationError, handle_validation_error)
    app.add_exception_handler(TimeoutError, handle_timeout)
    for storage_error in STORAGE_ERRORS:
        app.add_exception_handler(storage_error, handle_storage_error)
    return app


def create_app_from_env() -> FastAPI:
    settings = Settings.from_env()
    return create_app(lambda: open_service(settings), settings.request_timeout)


def main() -> None:
    settings = Settings.from_env()
    uvicorn.run(
        "leaderboard.transport.rest_app:create_app_from_env",
        factory=True,
        host="0.0.0.0",
        port=settings.http_port,
        log_level="warning",
    )


if __name__ == "__main__":
    main()
