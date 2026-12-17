"""The calculator's Prometheus metrics."""

import asyncio
from concurrent.futures import Future

import pytest
from httpx import ASGITransport, AsyncClient
from prometheus_client import REGISTRY
from test_calculator import FakeMessage, telemetry

from calculator import main
from calculator.catalog import Membership
from calculator.events import parse_point
from calculator.service import CatalogStore, GeofenceCalculator


class FakeIndex:
    version = "v1"
    margin_feet = 300.0
    skipped = 2

    def __len__(self):
        return 51

    def evaluate(self, latitude, longitude):
        return Membership(fences=(), near_fences=())


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels)


@pytest.fixture
def calculator(monkeypatch):
    """A calculator with an empty catalog, installed as the running service."""
    catalog = CatalogStore(None, margin_feet=300)
    catalog.index = FakeIndex()
    catalog.loaded_at = 1000.0

    def publish(data, attributes):
        future = Future()
        future.set_result("server-id")
        return future

    subject = GeofenceCalculator(catalog, publish)
    monkeypatch.setattr(main.app.state, "calculator", subject, raising=False)
    return subject


def test_messages_and_catalog_state_match_health(calculator):
    calculator.handle_message(FakeMessage(telemetry()))
    calculator.handle_message(FakeMessage(b"{}"))

    def messages(outcome):
        return sample("geofence_calculator_messages_total", outcome=outcome)

    assert messages("received") == 2
    assert messages("evaluated") == messages("published") == messages("invalid") == 1
    # Exported before they first happen, so the first one shows as an increase.
    assert messages("errors") == messages("publish_failed") == messages("in_fences") == 0
    assert sample("geofence_calculator_fences", state="active") == 51
    assert sample("geofence_calculator_fences", state="skipped") == 2

    checked = "geofence_calculator_catalog_checked_timestamp_seconds"
    assert sample(checked) == 1000.0  # the initial load, until the first check
    calculator.catalog.checked_at = 1030.0
    assert sample(checked) == 1030.0


def test_delay_runs_from_observation_to_publishing(calculator):
    name = "geofence_calculator_delay_seconds"
    count, total = sample(f"{name}_count"), sample(f"{name}_sum")
    evaluations = sample("geofence_calculator_evaluation_seconds_count")
    message = FakeMessage(telemetry())
    point = parse_point(message.data, message.attributes)

    calculator.published_at_factory = lambda: point.observed_at + 2500
    calculator.handle_message(message)
    assert sample(f"{name}_count") == count + 1
    assert sample(f"{name}_sum") == pytest.approx(total + 2.5)
    assert sample("geofence_calculator_evaluation_seconds_count") == evaluations + 1

    # A device clock ahead of ours counts as no delay.
    calculator.published_at_factory = lambda: point.observed_at - 2500
    calculator.handle_message(FakeMessage(telemetry()))
    assert sample(f"{name}_sum") == pytest.approx(total + 2.5)
    assert message.acked


def test_metrics_endpoint_serves_before_and_after_startup(calculator, monkeypatch):
    async def get():
        transport = ASGITransport(app=main.app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            return await client.get("/metrics")

    response = asyncio.run(get())
    assert response.status_code == 200
    assert "geofence_calculator_messages_total" in response.text

    monkeypatch.delattr(main.app.state, "calculator")
    response = asyncio.run(get())
    assert response.status_code == 200
    assert "geofence_calculator_messages_total{" not in response.text
