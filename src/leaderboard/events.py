"""The score event on the Kafka topic: its key and its JSON encoding.

JSON rather than Protobuf: the event has five fields, consumers are our own, and a readable
payload is worth more in `kafka-console-consumer` than a few bytes. The version field lets a
consumer refuse a format it does not know instead of misreading it.
"""

import json
from datetime import datetime

from leaderboard.domain import ScoreSubmission

EVENT_VERSION = 1


class MalformedEventError(ValueError):
    """The bytes on the topic are not a score event this consumer understands."""


def event_key(submission: ScoreSubmission) -> bytes:
    """Partition key = game and player (the SIS #1 design: key = user_id). All results of one
    player land in one partition, in order, and players spread evenly over partitions."""
    return f"{submission.game_id}:{submission.user_id}".encode()


def encode_event(submission: ScoreSubmission) -> bytes:
    return json.dumps(
        {
            "v": EVENT_VERSION,
            "game_id": submission.game_id,
            "match_id": submission.match_id,
            "user_id": submission.user_id,
            "score": submission.score,
            "played_at": submission.played_at.isoformat(),
        },
        separators=(",", ":"),
    ).encode()


def decode_event(payload: bytes) -> ScoreSubmission:
    try:
        data = json.loads(payload)
        version = data["v"]
        submission = ScoreSubmission(
            game_id=str(data["game_id"]),
            match_id=str(data["match_id"]),
            user_id=int(data["user_id"]),
            score=int(data["score"]),
            played_at=datetime.fromisoformat(data["played_at"]),
        )
    except (ValueError, KeyError, TypeError) as error:
        raise MalformedEventError(str(error)) from error
    if version != EVENT_VERSION:
        raise MalformedEventError(f"unknown event version {version}")
    return submission
