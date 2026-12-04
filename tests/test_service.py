import asyncio
from dataclasses import replace
from datetime import timedelta

import pytest
from fakeredis import FakeAsyncRedis

from leaderboard.domain import (
    IdempotencyConflictError,
    InvalidRequestError,
    PlayerNotRankedError,
    RateLimitedError,
    SubmitResult,
    Window,
)
from leaderboard.history import ScoredMatch
from leaderboard.service import LeaderboardService
from leaderboard.wiring import build_service
from tests.conftest import (
    NOW,
    TEST_SETTINGS,
    USERNAMES,
    FixedClock,
    InMemoryMatchHistory,
    InMemoryPlayerDirectory,
    InMemoryScoreLog,
    submission,
)


async def test_submitted_score_appears_in_every_window(service: LeaderboardService) -> None:
    await service.submit_score(submission(user_id=7, score=4820))

    for window in Window:
        page = await service.top("arena", window, limit=10, offset=0)
        assert [(entry.rank, entry.user_id, entry.score) for entry in page.entries] == [
            (1, 7, 4820)
        ]


async def test_leaderboard_keeps_the_best_score_not_the_last_one(
    service: LeaderboardService,
) -> None:
    await service.submit_score(submission(match_id="m-1", score=500))
    await service.submit_score(submission(match_id="m-2", score=300))

    page = await service.top("arena", Window.ALL_TIME, limit=10, offset=0)
    assert page.entries[0].score == 500


async def test_retry_with_the_same_match_id_is_a_replay(service: LeaderboardService) -> None:
    first = await service.submit_score(submission(match_id="m-1", score=500))
    retry = await service.submit_score(submission(match_id="m-1", score=500))

    assert first.replayed is False
    assert retry.replayed is True


async def test_same_match_id_with_another_payload_is_a_conflict(
    service: LeaderboardService,
) -> None:
    await service.submit_score(submission(match_id="m-1", score=500))

    with pytest.raises(IdempotencyConflictError):
        await service.submit_score(submission(match_id="m-1", score=900))


async def test_concurrent_requests_with_one_match_id_write_only_one_payload(
    service: LeaderboardService,
) -> None:
    results = await asyncio.gather(
        service.submit_score(submission(match_id="m-1", score=100)),
        service.submit_score(submission(match_id="m-1", score=999)),
        return_exceptions=True,
    )

    applied = [result for result in results if isinstance(result, SubmitResult)]
    conflicts = [result for result in results if isinstance(result, IdempotencyConflictError)]
    assert len(applied) == len(conflicts) == 1
    assert applied[0].replayed is False
    page = await service.top("arena", Window.DAILY, limit=10, offset=0)
    assert [entry.score for entry in page.entries] == [100]


async def test_concurrent_copies_of_one_request_are_written_once(
    service: LeaderboardService,
) -> None:
    results = await asyncio.gather(
        *(service.submit_score(submission(match_id="m-1", score=100)) for _ in range(5))
    )

    assert sorted(result.replayed for result in results) == [False, True, True, True, True]


async def test_equal_scores_are_ordered_by_who_reached_them_first(
    service: LeaderboardService,
) -> None:
    await service.submit_score(
        submission(match_id="late", user_id=2, score=100, played_at=NOW - timedelta(hours=1))
    )
    await service.submit_score(
        submission(match_id="early", user_id=3, score=100, played_at=NOW - timedelta(hours=2))
    )

    page = await service.top("arena", Window.DAILY, limit=10, offset=0)
    assert [entry.user_id for entry in page.entries] == [3, 2]


async def test_yesterdays_match_counts_for_the_week_but_not_for_today(
    service: LeaderboardService,
) -> None:
    await service.submit_score(submission(played_at=NOW - timedelta(days=1)))

    daily = await service.top("arena", Window.DAILY, limit=10, offset=0)
    weekly = await service.top("arena", Window.WEEKLY, limit=10, offset=0)
    assert daily.entries == []
    assert len(weekly.entries) == 1


async def test_standing_returns_rank_and_neighbours(service: LeaderboardService) -> None:
    for user_id in range(1, 21):
        await service.submit_score(
            submission(match_id=f"m-{user_id}", user_id=user_id, score=user_id * 10)
        )

    standing = await service.standing("arena", Window.ALL_TIME, user_id=10, around=2)

    assert (standing.player.rank, standing.player.score) == (11, 100)
    assert [entry.user_id for entry in standing.neighbors] == [12, 11, 9, 8]
    assert [entry.rank for entry in standing.neighbors] == [9, 10, 12, 13]


async def test_standing_of_the_leader_has_no_one_above(service: LeaderboardService) -> None:
    await service.submit_score(submission(match_id="a", user_id=1, score=10))
    await service.submit_score(submission(match_id="b", user_id=2, score=20))

    standing = await service.standing("arena", Window.ALL_TIME, user_id=2, around=5)

    assert standing.player.rank == 1
    assert [entry.user_id for entry in standing.neighbors] == [1]


async def test_ranks_carry_the_players_names(service: LeaderboardService) -> None:
    await service.submit_score(submission(match_id="a", user_id=1, score=30))
    await service.submit_score(submission(match_id="b", user_id=2, score=20))
    await service.submit_score(submission(match_id="c", user_id=3, score=10))

    page = await service.top("arena", Window.DAILY, limit=10, offset=0)
    standing = await service.standing("arena", Window.DAILY, user_id=2, around=1)

    assert [entry.username for entry in page.entries] == ["alice", "bob", ""]
    assert standing.player.username == "bob"
    assert [entry.username for entry in standing.neighbors] == ["alice", ""]


async def test_standing_of_an_unknown_player_is_not_found(service: LeaderboardService) -> None:
    with pytest.raises(PlayerNotRankedError):
        await service.standing("arena", Window.DAILY, user_id=404, around=5)


@pytest.mark.parametrize(("limit", "offset"), [(0, 0), (101, 0), (100, 901), (10, -1)])
async def test_page_limits_are_enforced(
    service: LeaderboardService, limit: int, offset: int
) -> None:
    with pytest.raises(InvalidRequestError):
        await service.top("arena", Window.DAILY, limit=limit, offset=offset)


@pytest.mark.parametrize(
    "changes",
    [
        {"match_id": ""},
        {"match_id": "has space"},
        {"game_id": "a" * 65},
        {"user_id": 0},
        {"score": -5},
        {"played_at": NOW + timedelta(hours=1)},
        {"played_at": NOW - timedelta(days=8)},
        {"played_at": NOW.replace(tzinfo=None)},
    ],
)
async def test_invalid_submissions_are_rejected(
    service: LeaderboardService, changes: dict[str, object]
) -> None:
    with pytest.raises(InvalidRequestError):
        await service.submit_score(submission(**changes))


async def test_accepted_match_is_recorded_with_its_best_results(
    service: LeaderboardService, history: InMemoryMatchHistory
) -> None:
    await service.submit_score(submission(match_id="m-1", score=100))
    await service.submit_score(submission(match_id="m-2", score=50))

    assert len(history.events) == 2
    assert len(history.best) == 3  # daily, weekly and all-time of one player
    page = await service.top("arena", Window.DAILY, limit=10, offset=0)
    assert [entry.score for entry in page.entries] == [100]


async def test_replay_is_recorded_once_and_conflict_not_at_all(
    service: LeaderboardService, history: InMemoryMatchHistory
) -> None:
    await service.submit_score(submission(match_id="m-1", score=100))
    await service.submit_score(submission(match_id="m-1", score=100))
    with pytest.raises(IdempotencyConflictError):
        await service.submit_score(submission(match_id="m-1", score=999))

    assert [event.score for event in history.events.values()] == [100]


async def test_history_lists_the_latest_matches_of_the_window(
    service: LeaderboardService, history: InMemoryMatchHistory
) -> None:
    for days_ago in range(3):
        played_at = NOW - timedelta(days=days_ago)
        await service.submit_score(submission(match_id=f"m-{days_ago}", played_at=played_at))
    # Recorded long ago, before the 7-day limit on new results: outside the 30-day window.
    old = submission(match_id="m-old", played_at=NOW - timedelta(days=40))
    await history.record_many([ScoredMatch(old, [])])

    matches = await service.history("arena", user_id=1, limit=2)

    assert [match.match_id for match in matches] == ["m-0", "m-1"]
    assert "m-old" not in [match.match_id for match in await service.history("arena", 1, 50)]


@pytest.mark.parametrize("limit", [0, 51])
async def test_history_limit_is_enforced(service: LeaderboardService, limit: int) -> None:
    with pytest.raises(InvalidRequestError):
        await service.history("arena", user_id=1, limit=limit)


async def test_leaderboard_shows_a_match_only_after_the_consumers_apply_it(
    service: LeaderboardService, score_log: InMemoryScoreLog
) -> None:
    score_log.deliver = False  # Kafka has the match, the consumers have not read it yet
    result = await service.submit_score(submission(user_id=10, score=500))

    assert result == SubmitResult(replayed=False)
    assert (await service.top("arena", Window.DAILY, limit=10, offset=0)).entries == []
    await score_log.drain()
    assert [
        entry.user_id for entry in (await service.top("arena", Window.DAILY, 10, 0)).entries
    ] == [10]


async def test_a_replay_is_published_again_and_a_conflict_is_not(
    service: LeaderboardService, score_log: InMemoryScoreLog
) -> None:
    score_log.deliver = False
    await service.submit_score(submission())
    await service.submit_score(submission())
    with pytest.raises(IdempotencyConflictError):
        await service.submit_score(submission(score=999))

    # The repeat covers a first attempt that claimed the match_id but never reached Kafka.
    assert [event.score for event in score_log.published] == [100, 100]


async def test_a_game_server_over_its_rate_is_refused(
    redis: FakeAsyncRedis, history: InMemoryMatchHistory, score_log: InMemoryScoreLog
) -> None:
    settings = replace(TEST_SETTINGS, write_rate_limit=1.0, write_burst=2.0)
    limited = build_service(
        redis, score_log, history, InMemoryPlayerDirectory(USERNAMES), settings, FixedClock(NOW)
    )
    await limited.submit_score(submission(match_id="m-1"))
    await limited.submit_score(submission(match_id="m-2"))

    with pytest.raises(RateLimitedError):
        await limited.submit_score(submission(match_id="m-3"))
    assert len(score_log.published) == 0  # delivered ones are drained; the refused one never sent


async def test_top_page_is_served_from_the_cache_within_its_ttl(
    redis: FakeAsyncRedis, history: InMemoryMatchHistory, score_log: InMemoryScoreLog
) -> None:
    players = InMemoryPlayerDirectory(USERNAMES)
    settings = replace(TEST_SETTINGS, top_cache_ttl=60.0)
    cached = build_service(redis, score_log, history, players, settings, FixedClock(NOW))
    await cached.submit_score(submission(user_id=1, score=100))

    first = await cached.top("arena", Window.DAILY, limit=10, offset=0)
    await cached.submit_score(submission(match_id="m-2", user_id=2, score=900))
    second = await cached.top("arena", Window.DAILY, limit=10, offset=0)

    assert second == first  # stale by design for up to the TTL (1 s in production)
    assert players.queries == 1
