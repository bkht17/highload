from datetime import UTC, datetime, timedelta, timezone

from leaderboard.domain import Window
from leaderboard.periods import DAILY_KEY_TTL, WEEKLY_KEY_TTL, PeriodResolver

EPOCH = datetime(2026, 1, 1, tzinfo=UTC)
resolver = PeriodResolver(EPOCH)


def test_daily_period_is_the_utc_calendar_day() -> None:
    period = resolver.resolve(Window.DAILY, datetime(2026, 10, 30, 23, 59, 59, tzinfo=UTC))
    assert period.label == "2026-10-30"
    assert period.starts_at == datetime(2026, 10, 30, tzinfo=UTC)
    assert period.key_ttl == DAILY_KEY_TTL


def test_moment_in_another_timezone_is_converted_to_utc_first() -> None:
    almaty = timezone(timedelta(hours=5))
    period = resolver.resolve(Window.DAILY, datetime(2026, 10, 31, 1, 0, tzinfo=almaty))
    assert period.label == "2026-10-30"


def test_weekly_period_is_the_iso_week_starting_on_monday() -> None:
    period = resolver.resolve(Window.WEEKLY, datetime(2026, 10, 30, 12, 0, tzinfo=UTC))
    assert period.label == "2026-W44"
    assert period.starts_at == datetime(2026, 10, 26, tzinfo=UTC)
    assert period.key_ttl == WEEKLY_KEY_TTL


def test_all_time_period_starts_at_the_game_epoch_and_never_expires() -> None:
    period = resolver.resolve(Window.ALL_TIME, datetime(2026, 10, 30, tzinfo=UTC))
    assert period.label == "all"
    assert period.starts_at == EPOCH
    assert period.key_ttl is None
