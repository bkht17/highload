"""Kafka consumer that keeps one projection (Redis or PostgreSQL) up to date.

At-least-once: a batch is applied first and its offsets are committed after. A crash between
the two redelivers the batch, which is harmless because both projections are idempotent. A batch
that fails on a transient error is retried with capped exponential backoff and full jitter, and
nothing is committed meanwhile, so no event is skipped while a store is down: the backlog waits
in Kafka (load levelling) and the API keeps accepting writes.
"""

import argparse
import asyncio
import logging
import random
import signal
import time
from collections.abc import Sequence
from typing import Protocol

from aiokafka import AIOKafkaConsumer, ConsumerRecord, TopicPartition
from aiokafka.errors import CommitFailedError
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from leaderboard.config import Settings
from leaderboard.domain import ScoreSubmission
from leaderboard.events import MalformedEventError, decode_event
from leaderboard.ports import Projection
from leaderboard.resilience import full_jitter_backoff
from leaderboard.wiring import STORAGE_ERRORS, open_projection

logger = logging.getLogger(__name__)

EVENTS = Counter("leaderboard_consumer_events_total", "Events applied", ["projection"])
MALFORMED = Counter(
    "leaderboard_consumer_malformed_total", "Events skipped as unreadable", ["projection"]
)
RETRIES = Counter(
    "leaderboard_consumer_retries_total", "Batches retried after a failure", ["projection"]
)
BATCH_SECONDS = Histogram(
    "leaderboard_consumer_batch_seconds",
    "Time to apply one batch to the projection",
    ["projection"],
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5),
)
LAG = Gauge(
    "leaderboard_consumer_lag", "Events in assigned partitions not yet applied", ["projection"]
)

type Batches = dict[TopicPartition, list[ConsumerRecord]]


class RecordSource(Protocol):
    """The part of AIOKafkaConsumer the loop uses; tests substitute an in-memory topic."""

    async def getmany(
        self, *partitions: TopicPartition, timeout_ms: int = 0, max_records: int | None = None
    ) -> Batches: ...

    async def commit(self, offsets: dict[TopicPartition, int] | None = None) -> None: ...

    def highwater(self, partition: TopicPartition) -> int | None: ...


class ProjectionConsumer:
    def __init__(
        self,
        source: RecordSource,
        projection: Projection,
        retryable: tuple[type[Exception], ...],
        batch_size: int,
        poll_timeout_ms: int,
        backoff_base: float = 0.1,
        backoff_cap: float = 5.0,
        rng: random.Random | None = None,
    ) -> None:
        self._source = source
        self._projection = projection
        self._retryable = retryable
        self._batch_size = batch_size
        self._poll_timeout_ms = poll_timeout_ms
        self._backoff_base = backoff_base
        self._backoff_cap = backoff_cap
        self._rng = rng or random.Random()
        self._lag: dict[TopicPartition, int] = {}

    async def run(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            await self.poll_once(stop)

    async def poll_once(self, stop: asyncio.Event) -> None:
        batches = await self._source.getmany(
            timeout_ms=self._poll_timeout_ms, max_records=self._batch_size
        )
        if not batches:
            return
        submissions = self._decode(batches)
        if submissions and not await self._apply_until_done(submissions, stop):
            return  # stopping mid-retry: nothing is committed, the batch will be redelivered
        await self._commit(batches)
        self._report_lag(batches)

    def _decode(self, batches: Batches) -> list[ScoreSubmission]:
        """An unreadable event can never be applied; retrying it would block its partition
        forever (a poison message), so it is logged, counted and skipped."""
        submissions = []
        for records in batches.values():
            for record in records:
                try:
                    submissions.append(decode_event(record.value))
                except MalformedEventError as error:
                    MALFORMED.labels(self._projection.name).inc()
                    logger.error("skipping event at %s:%s: %s", record.topic, record.offset, error)
        return submissions

    async def _apply_until_done(
        self, submissions: Sequence[ScoreSubmission], stop: asyncio.Event
    ) -> bool:
        attempt = 0
        while True:
            started = time.perf_counter()
            try:
                await self._projection.apply(submissions)
            except self._retryable as error:
                RETRIES.labels(self._projection.name).inc()
                pause = full_jitter_backoff(
                    attempt, self._backoff_base, self._backoff_cap, self._rng
                )
                logger.warning(
                    "%s batch of %d failed (%s), retry in %.2f s",
                    self._projection.name,
                    len(submissions),
                    error,
                    pause,
                )
                if await _stopped_within(stop, pause):
                    return False
                attempt += 1
                continue
            BATCH_SECONDS.labels(self._projection.name).observe(time.perf_counter() - started)
            EVENTS.labels(self._projection.name).inc(len(submissions))
            return True

    async def _commit(self, batches: Batches) -> None:
        """The committed offset is the next one to read, hence + 1."""
        offsets = {partition: records[-1].offset + 1 for partition, records in batches.items()}
        try:
            await self._source.commit(offsets)
        except CommitFailedError:
            # The partitions moved to another consumer during the batch (a rebalance). It will
            # read the batch again from the last committed offset; applying it twice is harmless.
            logger.warning("commit failed after a rebalance; the batch will be redelivered")

    def _report_lag(self, batches: Batches) -> None:
        for partition, records in batches.items():
            highwater = self._source.highwater(partition)
            if highwater is not None:
                self._lag[partition] = max(0, highwater - (records[-1].offset + 1))
        LAG.labels(self._projection.name).set(sum(self._lag.values()))


async def _stopped_within(stop: asyncio.Event, seconds: float) -> bool:
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except TimeoutError:
        return False
    return True


async def consume(settings: Settings, projection_name: str) -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signal_number in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(signal_number, stop.set)

    async with open_projection(settings, projection_name) as projection:
        source = AIOKafkaConsumer(
            settings.score_topic,
            bootstrap_servers=settings.kafka_bootstrap_servers,
            group_id=f"leaderboard-{projection.name}",
            client_id=f"leaderboard-{projection.name}",
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )
        await source.start()
        try:
            consumer = ProjectionConsumer(
                source,
                projection,
                retryable=STORAGE_ERRORS,
                batch_size=settings.consumer_batch_size,
                poll_timeout_ms=settings.consumer_poll_ms,
            )
            logger.info("consuming %s into %s", settings.score_topic, projection.name)
            await consumer.run(stop)
        finally:
            await source.stop()  # leaves the group, so its partitions move on at once


def main() -> None:
    parser = argparse.ArgumentParser(description="Apply the score log to one store.")
    parser.add_argument("projection", choices=["redis", "postgres"])
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    settings = Settings.from_env()
    start_http_server(settings.metrics_port)
    asyncio.run(consume(settings, args.projection))


if __name__ == "__main__":
    main()
