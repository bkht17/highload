"""Packs (score, time it was reached) into one Redis sorted-set score.

Redis orders equal scores by member name, which is unfair. Our rule: with equal scores,
whoever reached the score earlier ranks higher. Both values go into one number:

    composite = score * TIE_SLOTS + (TIE_SLOTS - 1 - elapsed)

`elapsed` is seconds since the period start (minutes for the all-time window), so an earlier
result leaves a larger tail and sorts higher. Redis keeps scores as IEEE-754 doubles, exact up
to 2**53, which caps the score at MAX_SCORE.
"""

from leaderboard.domain import InvalidRequestError, Window
from leaderboard.periods import Period

TIE_SLOTS = 10**7
MAX_SCORE = 2**53 // TIE_SLOTS - 1


class TieBreakEncoder:
    def encode(self, score: int, period: Period, elapsed_seconds: int) -> int:
        if not 0 <= score <= MAX_SCORE:
            raise InvalidRequestError(f"score must be between 0 and {MAX_SCORE}")
        elapsed = self._elapsed_units(period.window, elapsed_seconds)
        return score * TIE_SLOTS + (TIE_SLOTS - 1 - elapsed)

    def decode(self, composite: float) -> int:
        return int(composite) // TIE_SLOTS

    def _elapsed_units(self, window: Window, elapsed_seconds: int) -> int:
        units = elapsed_seconds // 60 if window is Window.ALL_TIME else elapsed_seconds
        if not 0 <= units < TIE_SLOTS:
            raise InvalidRequestError("played_at is outside the leaderboard period")
        return units
