"""Which period (day, ISO week, all time) a moment belongs to.

Every period gets its own Redis key, so a new day simply starts writing to a new key:
no reset job is needed, and old keys disappear through their TTL.
"""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from leaderboard.domain import Window

DAILY_KEY_TTL = timedelta(days=2)
WEEKLY_KEY_TTL = timedelta(days=14)


@dataclass(frozen=True, slots=True)
class Period:
    """A concrete period of a window, e.g. the day 2026-10-30 of the daily window."""

    window: Window
    label: str
    starts_at: datetime
    key_ttl: timedelta | None

    def elapsed_seconds(self, moment: datetime) -> int:
        return int((moment - self.starts_at).total_seconds())


class PeriodResolver:
    """Maps a moment (always treated as UTC) to the period of a window."""

    def __init__(self, game_epoch: datetime) -> None:
        self._game_epoch = game_epoch.astimezone(UTC)

    def resolve(self, window: Window, moment: datetime) -> Period:
        moment = moment.astimezone(UTC)
        day_start = moment.replace(hour=0, minute=0, second=0, microsecond=0)
        match window:
            case Window.DAILY:
                return Period(window, day_start.date().isoformat(), day_start, DAILY_KEY_TTL)
            case Window.WEEKLY:
                week_start = day_start - timedelta(days=day_start.weekday())
                iso_year, iso_week, _ = week_start.isocalendar()
                label = f"{iso_year}-W{iso_week:02d}"
                return Period(window, label, week_start, WEEKLY_KEY_TTL)
            case Window.ALL_TIME:
                return Period(window, "all", self._game_epoch, None)
