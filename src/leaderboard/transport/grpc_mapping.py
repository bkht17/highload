"""Translation between protobuf messages and domain objects, used by the gRPC server and client."""

from datetime import UTC

import grpc

from leaderboard.domain import (
    DependencyUnavailableError,
    IdempotencyConflictError,
    InvalidRequestError,
    LeaderboardError,
    MatchRecord,
    OverloadedError,
    PlayerNotRankedError,
    PlayerStanding,
    RankedEntry,
    RateLimitedError,
    ScoreSubmission,
    TopPage,
    Window,
)
from leaderboard.v1 import leaderboard_pb2 as pb

WINDOW_TO_PROTO: dict[Window, int] = {
    Window.DAILY: pb.WINDOW_DAILY,
    Window.WEEKLY: pb.WINDOW_WEEKLY,
    Window.ALL_TIME: pb.WINDOW_ALL_TIME,
}
WINDOW_FROM_PROTO: dict[int, Window] = {code: window for window, code in WINDOW_TO_PROTO.items()}

STATUS_BY_ERROR: dict[type[LeaderboardError], grpc.StatusCode] = {
    InvalidRequestError: grpc.StatusCode.INVALID_ARGUMENT,
    IdempotencyConflictError: grpc.StatusCode.ALREADY_EXISTS,
    PlayerNotRankedError: grpc.StatusCode.NOT_FOUND,
    RateLimitedError: grpc.StatusCode.RESOURCE_EXHAUSTED,
    OverloadedError: grpc.StatusCode.RESOURCE_EXHAUSTED,
    DependencyUnavailableError: grpc.StatusCode.UNAVAILABLE,
}
ERROR_BY_STATUS: dict[grpc.StatusCode, type[LeaderboardError]] = {
    code: error for error, code in STATUS_BY_ERROR.items()
}


def window_from_proto(value: int) -> Window:
    window = WINDOW_FROM_PROTO.get(value)
    if window is None:
        raise InvalidRequestError("window must be DAILY, WEEKLY or ALL_TIME")
    return window


def submission_from_proto(request: pb.SubmitScoreRequest) -> ScoreSubmission:
    if not request.HasField("played_at"):
        raise InvalidRequestError("played_at is required")
    return ScoreSubmission(
        game_id=request.game_id,
        match_id=request.match_id,
        user_id=request.user_id,
        score=request.score,
        played_at=request.played_at.ToDatetime(tzinfo=UTC),
    )


def submission_to_proto(submission: ScoreSubmission) -> pb.SubmitScoreRequest:
    request = pb.SubmitScoreRequest(
        game_id=submission.game_id,
        match_id=submission.match_id,
        user_id=submission.user_id,
        score=submission.score,
    )
    request.played_at.FromDatetime(submission.played_at)
    return request


def entry_to_proto(entry: RankedEntry) -> pb.LeaderboardEntry:
    return pb.LeaderboardEntry(
        rank=entry.rank, user_id=entry.user_id, score=entry.score, username=entry.username
    )


def entry_from_proto(message: pb.LeaderboardEntry) -> RankedEntry:
    return RankedEntry(
        rank=message.rank, user_id=message.user_id, score=message.score, username=message.username
    )


def top_page_to_proto(page: TopPage) -> pb.GetTopResponse:
    return pb.GetTopResponse(
        period=page.period, entries=[entry_to_proto(entry) for entry in page.entries]
    )


def top_page_from_proto(message: pb.GetTopResponse) -> TopPage:
    return TopPage(message.period, [entry_from_proto(entry) for entry in message.entries])


def standing_to_proto(standing: PlayerStanding) -> pb.GetPlayerStandingResponse:
    return pb.GetPlayerStandingResponse(
        period=standing.period,
        player=entry_to_proto(standing.player),
        neighbors=[entry_to_proto(entry) for entry in standing.neighbors],
    )


def standing_from_proto(message: pb.GetPlayerStandingResponse) -> PlayerStanding:
    return PlayerStanding(
        period=message.period,
        player=entry_from_proto(message.player),
        neighbors=[entry_from_proto(entry) for entry in message.neighbors],
    )


def match_to_proto(match: MatchRecord) -> pb.MatchRecord:
    message = pb.MatchRecord(match_id=match.match_id, score=match.score)
    message.played_at.FromDatetime(match.played_at)
    return message


def match_from_proto(message: pb.MatchRecord) -> MatchRecord:
    return MatchRecord(
        match_id=message.match_id,
        score=message.score,
        played_at=message.played_at.ToDatetime(tzinfo=UTC),
    )


def history_to_proto(matches: list[MatchRecord]) -> pb.GetMatchHistoryResponse:
    return pb.GetMatchHistoryResponse(matches=[match_to_proto(match) for match in matches])


def history_from_proto(message: pb.GetMatchHistoryResponse) -> list[MatchRecord]:
    return [match_from_proto(match) for match in message.matches]
