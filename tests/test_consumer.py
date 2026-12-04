import asyncio
import random
from collections.abc import Sequence
from typing import NamedTuple

from aiokafka import TopicPartition
from aiokafka.errors import CommitFailedError

from leaderboard.consumer import ProjectionConsumer
from leaderboard.domain import ScoreSubmission
from leaderboard.events import decode_event, encode_event, event_key
from tests.conftest import submission

PARTITION = TopicPartition("score-events", 0)


class FakeRecord(NamedTuple):
    topic: str
    partition: int
    offset: int
    value: bytes


class InMemoryTopic:
    """One partition of a topic, read in batches like AIOKafkaConsumer.getmany."""

    def __init__(self, payloads: Sequence[bytes], fail_commits: int = 0) -> None:
        self._records = [
            FakeRecord(PARTITION.topic, PARTITION.partition, offset, payload)
            for offset, payload in enumerate(payloads)
        ]
        self.position = 0
        self.committed: list[dict[TopicPartition, int]] = []
        self._fail_commits = fail_commits

    async def getmany(
        self, *_: TopicPartition, timeout_ms: int = 0, max_records: int | None = None
    ) -> dict[TopicPartition, list[FakeRecord]]:
        batch = self._records[self.position : self.position + (max_records or 1_000)]
        self.position += len(batch)
        return {PARTITION: batch} if batch else {}

    async def commit(self, offsets: dict[TopicPartition, int] | None = None) -> None:
        if self._fail_commits:
            self._fail_commits -= 1
            raise CommitFailedError("rebalanced")
        self.committed.append(offsets or {})

    def highwater(self, partition: TopicPartition) -> int:
        return len(self._records)


class RecordingProjection:
    name = "test"

    def __init__(self, failures: int = 0) -> None:
        self.batches: list[list[ScoreSubmission]] = []
        self._failures = failures

    async def apply(self, submissions: Sequence[ScoreSubmission]) -> None:
        if self._failures:
            self._failures -= 1
            raise ConnectionError("store down")
        self.batches.append(list(submissions))


def consumer(topic: InMemoryTopic, projection: RecordingProjection) -> ProjectionConsumer:
    return ProjectionConsumer(
        topic,
        projection,
        retryable=(ConnectionError,),
        batch_size=2,
        poll_timeout_ms=0,
        backoff_base=0.001,
        backoff_cap=0.002,
        rng=random.Random(1),
    )


def events(count: int) -> list[bytes]:
    return [encode_event(submission(match_id=f"m-{n}", user_id=n + 1)) for n in range(count)]


def test_event_survives_the_round_trip_through_the_topic() -> None:
    original = submission(match_id="m-7", user_id=42, score=4820)

    assert decode_event(encode_event(original)) == original
    assert event_key(original) == b"arena:42"


async def test_each_batch_is_applied_then_committed_past_its_last_offset() -> None:
    topic = InMemoryTopic(events(3))
    projection = RecordingProjection()
    loop = consumer(topic, projection)
    stop = asyncio.Event()

    await loop.poll_once(stop)
    await loop.poll_once(stop)

    assert [len(batch) for batch in projection.batches] == [2, 1]
    assert topic.committed == [{PARTITION: 2}, {PARTITION: 3}]


async def test_a_failed_batch_is_retried_and_committed_once() -> None:
    topic = InMemoryTopic(events(2))
    projection = RecordingProjection(failures=2)

    await consumer(topic, projection).poll_once(asyncio.Event())

    assert len(projection.batches) == 1
    assert topic.committed == [{PARTITION: 2}]


async def test_nothing_is_committed_when_stopped_during_a_retry() -> None:
    topic = InMemoryTopic(events(2))
    projection = RecordingProjection(failures=1_000)
    stop = asyncio.Event()
    stop.set()

    await consumer(topic, projection).poll_once(stop)

    assert projection.batches == []
    assert topic.committed == []


async def test_an_unreadable_event_is_skipped_not_retried_forever() -> None:
    topic = InMemoryTopic([b"not json", *events(1)])
    projection = RecordingProjection()

    await consumer(topic, projection).poll_once(asyncio.Event())

    assert [event.match_id for event in projection.batches[0]] == ["m-0"]
    assert topic.committed == [{PARTITION: 2}]


async def test_a_commit_lost_to_a_rebalance_does_not_stop_the_consumer() -> None:
    topic = InMemoryTopic(events(3), fail_commits=1)
    projection = RecordingProjection()
    loop = consumer(topic, projection)
    stop = asyncio.Event()

    await loop.poll_once(stop)
    await loop.poll_once(stop)

    assert topic.committed == [{PARTITION: 3}]
