"""Geofence calculator: which fences contain each vehicle's coordinates.

Reads `tuvok-telemetry` through its own subscription filtered to
`attributes:has_coordinates`, evaluates every message against the active
fences in PostgreSQL (held in memory, reloaded when the catalog changes) and
publishes a `vehicle.geofence.membership` event per message to
`TUVOK_GEOFENCE_TOPIC`. It keeps no per-vehicle state; transitions and
durations belong to a later consumer. See `calculator.events` for the event.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, Response, status
from google.cloud import pubsub_v1
from prometheus_client import CONTENT_TYPE_LATEST, REGISTRY, generate_latest
from tuvok_shared.database.database import Database

from calculator.catalog import DEFAULT_MARGIN_FEET
from calculator.metrics import CalculatorCollector
from calculator.service import (
    DEFAULT_STREAMS,
    OUTCOMES,
    CalculatorListener,
    CatalogStore,
    GeofenceCalculator,
    health_status,
)
from calculator.subscription import ensure_subscription, resource_path, subscription_filter

# uvicorn configures only its own loggers; without this, INFO is dropped and
# warnings print without their level.
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger(__name__)

GOOGLE_PROJECT_ID = os.getenv("GOOGLE_PROJECT_ID", "")
TELEMETRY_TOPIC = os.getenv("TELEMETRY_TOPIC", "tuvok-telemetry")
TUVOK_GEOFENCE_TOPIC = os.getenv("TUVOK_GEOFENCE_TOPIC", "").strip()
# Created on TELEMETRY_TOPIC at startup if missing. Each environment needs its
# own: Pub/Sub gives each message to only one reader of a subscription.
GEOFENCE_CALCULATOR_SUBSCRIPTION = os.getenv(
    "GEOFENCE_CALCULATOR_SUBSCRIPTION", "geofence-calculator"
).strip()
# Parallel Pub/Sub streams. Each may handle only about 30 messages a second;
# past about 12 they compete for the CPU and throughput falls.
GEOFENCE_CALCULATOR_STREAMS = int(
    os.getenv("GEOFENCE_CALCULATOR_STREAMS", str(DEFAULT_STREAMS))
)
# Fences within this many feet outside, and edge distances within this many
# feet inside, are reported (for boundary jitter handling downstream).
GEOFENCE_MARGIN_FEET = float(
    os.getenv("GEOFENCE_MARGIN_FEET", str(DEFAULT_MARGIN_FEET))
)
# How often to check the active catalog for added, edited or retired fences.
GEOFENCE_CATALOG_REFRESH_SECONDS = float(
    os.getenv("GEOFENCE_CATALOG_REFRESH_SECONDS", "30")
)
GEOFENCE_REPORT_SECONDS = float(os.getenv("GEOFENCE_REPORT_SECONDS", "60"))
# Health reports catalog_stale once refreshes have failed this long.
GEOFENCE_CATALOG_STALE_SECONDS = float(
    os.getenv("GEOFENCE_CATALOG_STALE_SECONDS", "300")
)

FILTER = subscription_filter(["coordinates"])


def _require_settings() -> None:
    if not TUVOK_GEOFENCE_TOPIC:
        raise RuntimeError("TUVOK_GEOFENCE_TOPIC is required")
    if not GEOFENCE_CALCULATOR_SUBSCRIPTION:
        raise RuntimeError("GEOFENCE_CALCULATOR_SUBSCRIPTION must not be empty")
    if GEOFENCE_CALCULATOR_STREAMS < 1:
        raise RuntimeError("GEOFENCE_CALCULATOR_STREAMS must be at least 1")
    if not GEOFENCE_MARGIN_FEET > 0:
        raise RuntimeError("GEOFENCE_MARGIN_FEET must be positive")


@asynccontextmanager
async def lifespan(app: FastAPI):
    _require_settings()
    subscription = resource_path(
        GOOGLE_PROJECT_ID, "subscriptions", GEOFENCE_CALCULATOR_SUBSCRIPTION
    )
    topic = resource_path(GOOGLE_PROJECT_ID, "topics", TELEMETRY_TOPIC)
    output_topic = resource_path(GOOGLE_PROJECT_ID, "topics", TUVOK_GEOFENCE_TOPIC)
    log.info(
        "Geofence calculator: subscription %r on topic %r filtered by %r, "
        "membership events to %r, margin %.0f ft, catalog refresh every %.0f s",
        subscription,
        topic,
        FILTER,
        output_topic,
        GEOFENCE_MARGIN_FEET,
        GEOFENCE_CATALOG_REFRESH_SECONDS,
    )

    database = Database()
    publisher = pubsub_v1.PublisherClient()
    subscriber: pubsub_v1.SubscriberClient | None = None
    listener: CalculatorListener | None = None
    tasks: list[asyncio.Task] = []

    def publish(data: bytes, attributes: dict[str, str]):
        return publisher.publish(output_topic, data, **attributes)

    try:
        await database.connect()
        if database.pool is None:
            raise RuntimeError("PostgreSQL pool creation failed")
        catalog = CatalogStore(database.pool, margin_feet=GEOFENCE_MARGIN_FEET)
        # Starting without fences would publish wrong memberships; fail instead.
        await catalog.load()
        calculator = GeofenceCalculator(catalog, publish)

        subscriber = pubsub_v1.SubscriberClient()
        created = await asyncio.to_thread(
            ensure_subscription,
            subscriber,
            subscription,
            topic,
            FILTER,
            setting="GEOFENCE_CALCULATOR_SUBSCRIPTION",
        )
        if created:
            log.info("Created Pub/Sub subscription %r", subscription)

        listener = CalculatorListener(
            subscriber,
            subscription,
            calculator,
            streams=GEOFENCE_CALCULATOR_STREAMS,
        )
        app.state.catalog = catalog
        app.state.calculator = calculator
        app.state.listener = listener
        tasks = [
            asyncio.create_task(catalog.run(GEOFENCE_CATALOG_REFRESH_SECONDS)),
            asyncio.create_task(calculator.run_reports(GEOFENCE_REPORT_SECONDS)),
        ]
        listener.start()
        yield
    finally:
        log.info("Stopping geofence calculator")
        if listener is not None:
            await listener.stop()
        for task in tasks:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        # Send the batches still buffered before exiting.
        await asyncio.to_thread(publisher.stop)
        if subscriber is not None:
            subscriber.close()
        await database.disconnect()


app = FastAPI(title="Geofence Calculator", version="0.1.0", lifespan=lifespan)


def _metrics_state():
    calculator = getattr(app.state, "calculator", None)
    if calculator is None:
        return None
    return calculator.counts(), calculator.catalog.health()


REGISTRY.register(CalculatorCollector(_metrics_state, OUTCOMES))


@app.get("/metrics", include_in_schema=False)
def metrics() -> Response:
    return Response(generate_latest(REGISTRY), media_type=CONTENT_TYPE_LATEST)


@app.get("/health", tags=["System"], summary="Health check")
async def health(response: Response) -> dict[str, object]:
    catalog: CatalogStore = app.state.catalog
    calculator: GeofenceCalculator = app.state.calculator
    listener: CalculatorListener = app.state.listener
    details = catalog.health()
    state = health_status(
        listener_running=listener.running,
        catalog=details,
        stale_after_seconds=GEOFENCE_CATALOG_STALE_SECONDS,
        now=time.time(),
    )
    if state == "unavailable":
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return {
        "status": state,
        "listener_running": listener.running,
        "output_topic": TUVOK_GEOFENCE_TOPIC,
        "margin_feet": GEOFENCE_MARGIN_FEET,
        "catalog": details,
        "counts": calculator.counts(),
    }
