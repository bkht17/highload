import datetime

from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class Window(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    WINDOW_UNSPECIFIED: _ClassVar[Window]
    WINDOW_DAILY: _ClassVar[Window]
    WINDOW_WEEKLY: _ClassVar[Window]
    WINDOW_ALL_TIME: _ClassVar[Window]
WINDOW_UNSPECIFIED: Window
WINDOW_DAILY: Window
WINDOW_WEEKLY: Window
WINDOW_ALL_TIME: Window

class SubmitScoreRequest(_message.Message):
    __slots__ = ("game_id", "match_id", "user_id", "score", "played_at")
    GAME_ID_FIELD_NUMBER: _ClassVar[int]
    MATCH_ID_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    SCORE_FIELD_NUMBER: _ClassVar[int]
    PLAYED_AT_FIELD_NUMBER: _ClassVar[int]
    game_id: str
    match_id: str
    user_id: int
    score: int
    played_at: _timestamp_pb2.Timestamp
    def __init__(self, game_id: _Optional[str] = ..., match_id: _Optional[str] = ..., user_id: _Optional[int] = ..., score: _Optional[int] = ..., played_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class SubmitScoreResponse(_message.Message):
    __slots__ = ("replayed",)
    REPLAYED_FIELD_NUMBER: _ClassVar[int]
    replayed: bool
    def __init__(self, replayed: _Optional[bool] = ...) -> None: ...

class GetTopRequest(_message.Message):
    __slots__ = ("game_id", "window", "limit", "offset")
    GAME_ID_FIELD_NUMBER: _ClassVar[int]
    WINDOW_FIELD_NUMBER: _ClassVar[int]
    LIMIT_FIELD_NUMBER: _ClassVar[int]
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    game_id: str
    window: Window
    limit: int
    offset: int
    def __init__(self, game_id: _Optional[str] = ..., window: _Optional[_Union[Window, str]] = ..., limit: _Optional[int] = ..., offset: _Optional[int] = ...) -> None: ...

class LeaderboardEntry(_message.Message):
    __slots__ = ("rank", "user_id", "score", "username")
    RANK_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    SCORE_FIELD_NUMBER: _ClassVar[int]
    USERNAME_FIELD_NUMBER: _ClassVar[int]
    rank: int
    user_id: int
    score: int
    username: str
    def __init__(self, rank: _Optional[int] = ..., user_id: _Optional[int] = ..., score: _Optional[int] = ..., username: _Optional[str] = ...) -> None: ...

class GetTopResponse(_message.Message):
    __slots__ = ("period", "entries")
    PERIOD_FIELD_NUMBER: _ClassVar[int]
    ENTRIES_FIELD_NUMBER: _ClassVar[int]
    period: str
    entries: _containers.RepeatedCompositeFieldContainer[LeaderboardEntry]
    def __init__(self, period: _Optional[str] = ..., entries: _Optional[_Iterable[_Union[LeaderboardEntry, _Mapping]]] = ...) -> None: ...

class GetPlayerStandingRequest(_message.Message):
    __slots__ = ("game_id", "window", "user_id", "around")
    GAME_ID_FIELD_NUMBER: _ClassVar[int]
    WINDOW_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    AROUND_FIELD_NUMBER: _ClassVar[int]
    game_id: str
    window: Window
    user_id: int
    around: int
    def __init__(self, game_id: _Optional[str] = ..., window: _Optional[_Union[Window, str]] = ..., user_id: _Optional[int] = ..., around: _Optional[int] = ...) -> None: ...

class GetPlayerStandingResponse(_message.Message):
    __slots__ = ("period", "player", "neighbors")
    PERIOD_FIELD_NUMBER: _ClassVar[int]
    PLAYER_FIELD_NUMBER: _ClassVar[int]
    NEIGHBORS_FIELD_NUMBER: _ClassVar[int]
    period: str
    player: LeaderboardEntry
    neighbors: _containers.RepeatedCompositeFieldContainer[LeaderboardEntry]
    def __init__(self, period: _Optional[str] = ..., player: _Optional[_Union[LeaderboardEntry, _Mapping]] = ..., neighbors: _Optional[_Iterable[_Union[LeaderboardEntry, _Mapping]]] = ...) -> None: ...

class GetMatchHistoryRequest(_message.Message):
    __slots__ = ("game_id", "user_id", "limit")
    GAME_ID_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    LIMIT_FIELD_NUMBER: _ClassVar[int]
    game_id: str
    user_id: int
    limit: int
    def __init__(self, game_id: _Optional[str] = ..., user_id: _Optional[int] = ..., limit: _Optional[int] = ...) -> None: ...

class MatchRecord(_message.Message):
    __slots__ = ("match_id", "score", "played_at")
    MATCH_ID_FIELD_NUMBER: _ClassVar[int]
    SCORE_FIELD_NUMBER: _ClassVar[int]
    PLAYED_AT_FIELD_NUMBER: _ClassVar[int]
    match_id: str
    score: int
    played_at: _timestamp_pb2.Timestamp
    def __init__(self, match_id: _Optional[str] = ..., score: _Optional[int] = ..., played_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class GetMatchHistoryResponse(_message.Message):
    __slots__ = ("matches",)
    MATCHES_FIELD_NUMBER: _ClassVar[int]
    matches: _containers.RepeatedCompositeFieldContainer[MatchRecord]
    def __init__(self, matches: _Optional[_Iterable[_Union[MatchRecord, _Mapping]]] = ...) -> None: ...
