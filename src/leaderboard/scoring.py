"""Turns a match result into the composite score of every leaderboard it belongs to.

Shared by the Redis and PostgreSQL projections, so both stores rank a match identically.
"""

from leaderboard.domain import ScoreSubmission, Window
from leaderboard.periods import Period, PeriodResolver
from leaderboard.ranking import TieBreakEncoder

type BoardScore = tuple[Period, int]


class ScoreCalculator:
    def __init__(self, periods: PeriodResolver, encoder: TieBreakEncoder) -> None:
        self._periods = periods
        self._encoder = encoder

    def board_scores(self, submission: ScoreSubmission) -> list[BoardScore]:
        """One (period, composite) per window. The period comes from played_at, not from the
        processing time: a match played at 23:59:59 counts for that day even if it is consumed
        after midnight."""
        scores = []
        for window in Window:
            period = self._periods.resolve(window, submission.played_at)
            elapsed = period.elapsed_seconds(submission.played_at)
            scores.append((period, self._encoder.encode(submission.score, period, elapsed)))
        return scores
