"""JSON bodies of the REST baseline, shared by the REST server and the REST client."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel

from leaderboard.domain import MatchRecord, PlayerStanding, RankedEntry, TopPage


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
    username: str = ""

    @classmethod
    def from_domain(cls, entry: RankedEntry) -> "EntryModel":
        return cls(
            rank=entry.rank, user_id=entry.user_id, score=entry.score, username=entry.username
        )

    def to_domain(self) -> RankedEntry:
        return RankedEntry(
            rank=self.rank, user_id=self.user_id, score=self.score, username=self.username
        )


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


class MatchModel(BaseModel):
    match_id: str
    score: int
    played_at: datetime

    @classmethod
    def from_domain(cls, match: MatchRecord) -> "MatchModel":
        return cls(match_id=match.match_id, score=match.score, played_at=match.played_at)

    def to_domain(self) -> MatchRecord:
        return MatchRecord(self.match_id, self.score, self.played_at)


class HistoryReply(BaseModel):
    matches: list[MatchModel]

    @classmethod
    def from_domain(cls, matches: list[MatchRecord]) -> "HistoryReply":
        return cls(matches=[MatchModel.from_domain(match) for match in matches])

    def to_domain(self) -> list[MatchRecord]:
        return [match.to_domain() for match in self.matches]


class ErrorReply(BaseModel):
    detail: str
