"""The client interface both protocol clients implement, so callers can swap gRPC and REST."""

from typing import Protocol

from leaderboard.domain import (
    MatchRecord,
    PlayerStanding,
    ScoreSubmission,
    SubmitResult,
    TopPage,
    Window,
)


class LeaderboardClient(Protocol):
    async def submit_score(self, submission: ScoreSubmission) -> SubmitResult: ...

    async def top(self, game_id: str, window: Window, limit: int, offset: int) -> TopPage: ...

    async def standing(
        self, game_id: str, window: Window, user_id: int, around: int
    ) -> PlayerStanding: ...

    async def history(self, game_id: str, user_id: int, limit: int) -> list[MatchRecord]: ...

    async def close(self) -> None: ...
