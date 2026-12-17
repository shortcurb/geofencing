"""Evaluate each telemetry message against the fence catalog and publish it.

Several Pub/Sub streams deliver messages to `GeofenceCalculator.handle_message`
on a single thread (see `CalculatorListener`). Evaluation takes microseconds to
a few milliseconds, so one thread is enough, and it must stay one: evaluating
the same fences on two threads at once can crash the process.

A message is acked only once its membership event is published, and nacked
(redelivered) if publishing fails, so an outage of the output topic loses
nothing within the subscription's retention. Messages that are not valid
telemetry with coordinates are acked and counted, since retrying cannot fix
them.

`CatalogStore` loads the active fences from PostgreSQL, rebuilds the index off
the event loop and swaps it in whole; messages always see one complete catalog.
"""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from collections import Counter
from collections.abc import Callable, Mapping
from concurrent.futures import CancelledError, Future, ThreadPoolExecutor
from typing import Any

import asyncpg
from google.cloud import pubsub_v1
from google.cloud.pubsub_v1.subscriber.futures import StreamingPullFuture
from google.cloud.pubsub_v1.subscriber.scheduler import ThreadScheduler

from app.repositories.geofences import SELECT_FENCES
from calculator.catalog import FenceIndex, build_index
from calculator.events import membership_event, parse_point, unix_time_milliseconds
from calculator.metrics import DELAY_SECONDS, EVALUATION_SECONDS

log = logging.getLogger(__name__)

RECEIVED = "received"
INVALID = "invalid"
EVALUATED = "evaluated"
IN_FENCES = "in_fences"
PUBLISHED = "published"
PUBLISH_FAILED = "publish_failed"
ERRORS = "errors"
OUTCOMES = (RECEIVED, INVALID, EVALUATED, IN_FENCES, PUBLISHED, PUBLISH_FAILED, ERRORS)

# See CalculatorListener for why one stream is not enough.
DEFAULT_STREAMS = 12

CATALOG_VERSION_SQL = """
SELECT md5(coalesce(
    string_agg(id::text || ':' || revision::text, ',' ORDER BY id), ''
))
FROM geofences
WHERE active
"""


class CatalogStore:
    """The current `FenceIndex`, reloaded when the active catalog changes."""

    def __init__(
        self,
        pool: asyncpg.Pool,
        *,
        margin_feet: float,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.pool = pool
        self.margin_feet = margin_feet
        self.clock = clock
        self.index: FenceIndex | None = None
        self.loaded_at: float | None = None
        self.checked_at: float | None = None
        self.last_error: str | None = None
        self.failing_since: float | None = None

    async def current_version(self) -> str:
        return await self.pool.fetchval(CATALOG_VERSION_SQL)

    async def load(self) -> FenceIndex:
        """Read the active catalog and its version in one snapshot, then index it."""
        async with self.pool.acquire() as connection:
            async with connection.transaction(isolation="repeatable_read", readonly=True):
                version = await connection.fetchval(CATALOG_VERSION_SQL)
                rows = await connection.fetch(SELECT_FENCES + " WHERE active ORDER BY id")
        index = await asyncio.to_thread(
            build_index,
            [dict(row) for row in rows],
            version=version,
            margin_feet=self.margin_feet,
        )
        self.index = index
        self.loaded_at = self.clock()
        log.info(
            "Loaded geofence catalog %s: %d fences%s",
            version,
            len(index),
            f", {index.skipped} skipped" if index.skipped else "",
        )
        return index

    async def refresh(self) -> bool:
        """Reload if the active catalog changed; True if a new index was loaded.

        Failures keep the previous index and are logged, not raised.
        """
        try:
            version = await self.current_version()
            changed = self.index is None or version != self.index.version
            if changed:
                await self.load()
        except Exception as error:
            self.last_error = f"{type(error).__name__}: {error}"
            if self.failing_since is None:
                self.failing_since = self.clock()
            log.warning(
                "Could not refresh the geofence catalog (still using %s): %s",
                None if self.index is None else self.index.version,
                self.last_error,
            )
            return False
        self.checked_at = self.clock()
        if self.failing_since is not None:
            log.info("Geofence catalog refresh recovered")
        self.failing_since = None
        self.last_error = None
        return changed

    async def run(self, interval_seconds: float) -> None:
        while True:
            await asyncio.sleep(interval_seconds)
            await self.refresh()

    def health(self) -> dict[str, Any]:
        index = self.index
        return {
            "version": None if index is None else index.version,
            "fences": 0 if index is None else len(index),
            "skipped_fences": 0 if index is None else index.skipped,
            "loaded_at": self.loaded_at,
            "checked_at": self.checked_at,
            "refresh_failing_since": self.failing_since,
            "last_error": self.last_error,
        }


class GeofenceCalculator:
    """Turn telemetry messages into membership events.

    `publish(data, attributes)` sends one event and returns its Pub/Sub future.
    Counters are shared between the Pub/Sub thread, publish callbacks and the
    event loop, so they are guarded by a lock.
    """

    def __init__(
        self,
        catalog: CatalogStore,
        publish: Callable[[bytes, dict[str, str]], Future],
        *,
        published_at_factory: Callable[[], int] = unix_time_milliseconds,
    ) -> None:
        self.catalog = catalog
        self.publish = publish
        self.published_at_factory = published_at_factory
        self._lock = threading.Lock()
        self._totals: Counter[str] = Counter()
        self._interval: Counter[str] = Counter()

    def _count(self, name: str) -> None:
        with self._lock:
            self._totals[name] += 1
            self._interval[name] += 1

    def handle_message(self, message: Any) -> None:
        self._count(RECEIVED)
        try:
            with EVALUATION_SECONDS.time():
                self._handle(message)
        except Exception:
            # Unexpected: retrying is the safe default.
            self._count(ERRORS)
            log.exception("Failed to evaluate telemetry message %s", message.message_id)
            message.nack()

    def _handle(self, message: Any) -> None:
        point = parse_point(message.data, message.attributes)
        if point is None:
            self._count(INVALID)
            message.ack()
            return
        index = self.catalog.index
        if index is None:
            raise RuntimeError("no geofence catalog is loaded")
        membership = index.evaluate(point.latitude, point.longitude)
        self._count(EVALUATED)
        if membership.fences:
            self._count(IN_FENCES)
        data, attributes = membership_event(
            point,
            membership,
            catalog_version=index.version,
            margin_feet=index.margin_feet,
            published_at=self.published_at_factory(),
        )
        future = self.publish(data, attributes)
        future.add_done_callback(lambda done: self._published(message, point.observed_at, done))

    def _published(self, message: Any, observed_at: int, future: Future) -> None:
        try:
            future.result()
        except Exception as error:
            self._count(PUBLISH_FAILED)
            log.debug("Publishing membership event failed: %s", error)
            message.nack()
            return
        self._count(PUBLISHED)
        message.ack()
        # A device clock running ahead would make this negative.
        DELAY_SECONDS.observe(max(0, self.published_at_factory() - observed_at) / 1000)

    def counts(self) -> dict[str, int]:
        with self._lock:
            return dict(self._totals)

    def report(self) -> None:
        """Log the problems of the interval since the last report."""
        with self._lock:
            interval, self._interval = self._interval, Counter()
        if interval[PUBLISH_FAILED]:
            level = logging.ERROR if not interval[PUBLISHED] else logging.WARNING
            log.log(
                level,
                "%d of %d membership events failed to publish in the last "
                "interval; their telemetry will be redelivered",
                interval[PUBLISH_FAILED],
                interval[PUBLISH_FAILED] + interval[PUBLISHED],
            )
        if interval[ERRORS]:
            log.error(
                "%d telemetry messages failed evaluation in the last interval",
                interval[ERRORS],
            )
        if interval[INVALID]:
            log.warning(
                "%d telemetry messages had no valid coordinates in the last interval",
                interval[INVALID],
            )

    async def run_reports(self, interval_seconds: float) -> None:
        while True:
            await asyncio.sleep(interval_seconds)
            self.report()


class _SharedThreadScheduler(ThreadScheduler):
    """Runs one stream's callbacks on an executor that other streams also use.

    The base class shuts its executor down with its stream, which would stop
    the other streams' callbacks too. `CalculatorListener` does it instead.
    """

    def shutdown(self, await_msg_callbacks: bool = False) -> list[Any]:
        return []


class CalculatorListener:
    """Stream the calculator's subscription into `GeofenceCalculator`.

    The Pub/Sub client confirms receipt of each response with a blocking call
    before it reads the next one. Pub/Sub can send one message per response (it
    appears to for a large backlog), so one stream may handle only one message
    per round trip: 30 a second at 30 ms. More callback threads do not help;
    more streams do.

    `max_messages` is the limit for all streams together.
    """

    def __init__(
        self,
        subscriber: pubsub_v1.SubscriberClient,
        subscription: str,
        calculator: GeofenceCalculator,
        *,
        streams: int = DEFAULT_STREAMS,
        max_messages: int = 1000,
    ) -> None:
        if streams < 1:
            raise ValueError("streams must be at least 1")
        self.subscriber = subscriber
        self.subscription = subscription
        self.calculator = calculator
        self.streams = streams
        self.max_messages = max_messages
        self._executor: ThreadPoolExecutor | None = None
        self._futures: list[StreamingPullFuture] = []

    @property
    def running(self) -> bool:
        """Whether every stream is open; the client reopens dropped ones itself."""
        return bool(self._futures) and not any(future.done() for future in self._futures)

    def start(self) -> None:
        if self._futures:
            return
        # One worker for every stream: fences must not be evaluated in parallel.
        self._executor = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="geofence-calculator"
        )
        flow_control = pubsub_v1.types.FlowControl(
            max_messages=max(1, self.max_messages // self.streams)
        )
        for _ in range(self.streams):
            future = self.subscriber.subscribe(
                self.subscription,
                callback=self.calculator.handle_message,
                flow_control=flow_control,
                scheduler=_SharedThreadScheduler(executor=self._executor),
            )
            future.add_done_callback(_stream_finished)
            self._futures.append(future)
        log.info("Listening on %s with %d streams", self.subscription, self.streams)

    async def stop(self) -> None:
        futures, self._futures = self._futures, []
        executor, self._executor = self._executor, None
        await asyncio.gather(
            *(asyncio.to_thread(_cancel_stream, future) for future in futures)
        )
        if executor is not None:
            # Messages not started yet are redelivered once their lease expires.
            await asyncio.to_thread(executor.shutdown, cancel_futures=True)


def _stream_finished(future: StreamingPullFuture) -> None:
    if future.cancelled():
        return
    exception = future.exception()
    if exception is not None:
        log.error("Geofence calculator stopped listening to Pub/Sub: %s", exception)


def _cancel_stream(future: StreamingPullFuture) -> None:
    future.cancel()
    try:
        future.result(timeout=30)
    except (CancelledError, TimeoutError):
        pass
    except Exception:
        log.exception("Geofence calculator listener stopped with an error")


def health_status(
    *, listener_running: bool, catalog: Mapping[str, Any], stale_after_seconds: float, now: float
) -> str:
    if not listener_running or catalog["version"] is None:
        return "unavailable"
    failing_since = catalog["refresh_failing_since"]
    if failing_since is not None and now - failing_since >= stale_after_seconds:
        return "catalog_stale"
    return "ok"
