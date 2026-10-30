from datetime import UTC, datetime, timedelta

import pytest

from leaderboard.domain import InvalidRequestError, Window
from leaderboard.periods import PeriodResolver
from leaderboard.ranking import MAX_SCORE, TieBreakEncoder

EPOCH = datetime(2026, 1, 1, tzinfo=UTC)
MOMENT = datetime(2026, 10, 30, 12, 0, tzinfo=UTC)

periods = PeriodResolver(EPOCH)
encoder = TieBreakEncoder()


def test_encoded_score_decodes_back() -> None:
    period = periods.resolve(Window.DAILY, MOMENT)
    composite = encoder.encode(4820, period, period.elapsed_seconds(MOMENT))
    assert encoder.decode(float(composite)) == 4820


def test_equal_scores_rank_the_earlier_result_higher() -> None:
    period = periods.resolve(Window.DAILY, MOMENT)
    earlier = encoder.encode(5120, period, elapsed_seconds=3600)
    later = encoder.encode(5120, period, elapsed_seconds=7200)
    assert earlier > later


def test_a_higher_score_always_beats_an_earlier_time() -> None:
    period = periods.resolve(Window.WEEKLY, MOMENT)
    late_high = encoder.encode(101, period, elapsed_seconds=600_000)
    early_low = encoder.encode(100, period, elapsed_seconds=0)
    assert late_high > early_low


def test_maximum_score_survives_the_round_trip_through_a_double() -> None:
    period = periods.resolve(Window.ALL_TIME, MOMENT)
    composite = encoder.encode(MAX_SCORE, period, period.elapsed_seconds(MOMENT))
    assert encoder.decode(float(composite)) == MAX_SCORE


@pytest.mark.parametrize("score", [-1, MAX_SCORE + 1])
def test_scores_outside_the_safe_range_are_rejected(score: int) -> None:
    period = periods.resolve(Window.DAILY, MOMENT)
    with pytest.raises(InvalidRequestError):
        encoder.encode(score, period, elapsed_seconds=0)


def test_all_time_window_counts_minutes_since_the_game_epoch() -> None:
    period = periods.resolve(Window.ALL_TIME, MOMENT)
    two_minutes_later = encoder.encode(
        1, period, period.elapsed_seconds(EPOCH + timedelta(minutes=2))
    )
    one_minute_later = encoder.encode(
        1, period, period.elapsed_seconds(EPOCH + timedelta(minutes=1))
    )
    assert one_minute_later - two_minutes_later == 1
