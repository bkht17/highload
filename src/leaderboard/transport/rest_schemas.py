"""JSON bodies of the REST baseline, shared by the REST server and the REST client."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel

from leaderboard.domain import PlayerStanding, RankedEntry, TopPage


class SubmitScoreBody(BaseModel):
    match_id: str
    user_id: int
    score: int
    played_at: datetime


class SubmitScoreReply(BaseModel):
    status: Literal["accepted"] = "accepted"
    replayed: bool


class EntryModel(BaseModel):
    rank: int
    user_id: int
    score: int

    @classmethod
    def from_domain(cls, entry: RankedEntry) -> "EntryModel":
        return cls(rank=entry.rank, user_id=entry.user_id, score=entry.score)

    def to_domain(self) -> RankedEntry:
        return RankedEntry(rank=self.rank, user_id=self.user_id, score=self.score)


class TopReply(BaseModel):
    period: str
    entries: list[EntryModel]

    @classmethod
    def from_domain(cls, page: TopPage) -> "TopReply":
        return cls(period=page.period, entries=[EntryModel.from_domain(e) for e in page.entries])

    def to_domain(self) -> TopPage:
        return TopPage(self.period, [entry.to_domain() for entry in self.entries])


class StandingReply(BaseModel):
    period: str
    player: EntryModel
    neighbors: list[EntryModel]

    @classmethod
    def from_domain(cls, standing: PlayerStanding) -> "StandingReply":
        return cls(
            period=standing.period,
            player=EntryModel.from_domain(standing.player),
            neighbors=[EntryModel.from_domain(entry) for entry in standing.neighbors],
        )

    def to_domain(self) -> PlayerStanding:
        return PlayerStanding(
            self.period, self.player.to_domain(), [entry.to_domain() for entry in self.neighbors]
        )


class ErrorReply(BaseModel):
    detail: str
