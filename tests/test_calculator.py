import asyncio
import json
import logging
import threading
import uuid
from concurrent.futures import Future
from unittest.mock import MagicMock

import pytest
from pyproj import Geod

from calculator.catalog import Inside, Near, build_index
from calculator.events import (
    EVENT_TYPE,
    event_id_for,
    membership_event,
    parse_point,
)
from calculator.service import (
    CalculatorListener,
    CatalogStore,
    GeofenceCalculator,
    health_status,
)
from calculator.subscription import ensure_subscription

GEOD = Geod(ellps="WGS84")
# Test geometry is laid out in meters; the calculator reports feet.
FT = 1 / 0.3048

# A "C"-shaped lot with a square hole in its lower arm (longitude first).
C_LOT = {
    "type": "Polygon",
    "coordinates": [
        [
            [-104.9900, 39.7400], [-104.9800, 39.7400], [-104.9800, 39.7430],
            [-104.9870, 39.7430], [-104.9870, 39.7470], [-104.9800, 39.7470],
            [-104.9800, 39.7500], [-104.9900, 39.7500], [-104.9900, 39.7400],
        ],
        [
            [-104.9890, 39.7410], [-104.9880, 39.7410], [-104.9880, 39.7420],
            [-104.9890, 39.7420], [-104.9890, 39.7410],
        ],
    ],
}
# Roughly Colorado: edges hundreds of kilometres long.
STATE = {
    "type": "Polygon",
    "coordinates": [
        [[-109.05, 37.0], [-102.05, 37.0], [-102.05, 41.0], [-109.05, 41.0], [-109.05, 37.0]]
    ],
}


def fence_row(geometry, *, shape_type="polygon", radius=None, name="fence", **extra):
    row = {
        "id": uuid.uuid4(),
        "name": name,
        "category": "client",
        "client_id": "123",
        "shape_type": shape_type,
        "geometry": geometry,
        "radius_feet": radius,
        "revision": 1,
    }
    row.update(extra)
    return row


def offset(lon, lat, azimuth, meters):
    """The point `meters` from (lon, lat) along `azimuth` degrees."""
    new_lon, new_lat, _ = GEOD.fwd(lon, lat, azimuth, meters)
    return new_lon, new_lat


def evaluate(index, lon, lat):
    return index.evaluate(lat, lon)


@pytest.fixture
def lot_index():
    return build_index([fence_row(C_LOT, name="Lot A")], version="v1")


def test_point_deep_inside_reports_membership_without_distance(lot_index):
    membership = evaluate(lot_index, -104.9835, 39.7415)
    assert [item.fence.name for item in membership.fences] == ["Lot A"]
    assert membership.fences[0].distance_to_edge_feet is None
    assert membership.near_fences == ()


def test_point_near_inside_edge_reports_distance(lot_index):
    lon, lat = offset(-104.9850, 39.7400, 0, 40)
    (inside,) = evaluate(lot_index, lon, lat).fences
    assert inside.distance_to_edge_feet == pytest.approx(40 * FT, abs=0.2 * FT)


def test_point_on_edge_is_inside_at_zero_feet(lot_index):
    (inside,) = evaluate(lot_index, -104.9850, 39.7400).fences
    assert inside.distance_to_edge_feet == pytest.approx(0 * FT, abs=0.1 * FT)


def test_point_just_outside_is_near_with_distance(lot_index):
    lon, lat = offset(-104.9850, 39.7400, 180, 50)
    membership = evaluate(lot_index, lon, lat)
    assert membership.fences == ()
    (near,) = membership.near_fences
    assert near.fence.name == "Lot A"
    assert near.distance_feet == pytest.approx(50 * FT, abs=0.2 * FT)


def test_hole_is_outside_and_measured_to_the_hole_edge(lot_index):
    membership = evaluate(lot_index, -104.9885, 39.7415)
    assert membership.fences == ()
    (near,) = membership.near_fences
    # The hole is about 85 x 111 m; its centre is ~43 m (140 ft) from its east/west edges.
    assert 35 * FT < near.distance_feet < 50 * FT


def test_concave_notch_and_far_points_are_absent(lot_index):
    # In the C's notch, more than 100 m from every edge.
    assert evaluate(lot_index, -104.9830, 39.7450).fences == ()
    assert evaluate(lot_index, -104.9830, 39.7450).near_fences == ()
    assert evaluate(lot_index, -104.95, 39.70).near_fences == ()


def test_long_straight_edges_measure_correctly_far_from_the_fence_centre():
    index = build_index([fence_row(STATE, category="political", client_id=None)], version="v")
    # 50 m inside the southern and northern borders, far from any vertex.
    for border_lat, azimuth in ((37.0, 0), (41.0, 180)):
        lon, lat = offset(-105.55, border_lat, azimuth, 50)
        (inside,) = evaluate(index, lon, lat).fences
        assert inside.distance_to_edge_feet == pytest.approx(50 * FT, abs=0.5 * FT)
    lon, lat = offset(-108.9, 37.0, 180, 30)
    (near,) = evaluate(index, lon, lat).near_fences
    assert near.distance_feet == pytest.approx(30 * FT, abs=0.5 * FT)
    (inside,) = evaluate(index, -105.5, 39.0).fences
    assert inside.distance_to_edge_feet is None


def test_circle_uses_geodesic_distance_from_its_centre():
    centre = (-104.99, 39.74)
    index = build_index(
        [fence_row({"type": "Point", "coordinates": list(centre)}, shape_type="circle", radius=200.0 * FT)],
        version="v",
    )
    cases = {50: ("inside", None), 150: ("inside", 50), 199: ("inside", 1), 250: ("near", 50)}
    for meters, (kind, expected) in cases.items():
        lon, lat = offset(*centre, 37, meters)
        membership = evaluate(index, lon, lat)
        if kind == "inside":
            (item,) = membership.fences
            if expected is None:
                assert item.distance_to_edge_feet is None
            else:
                assert item.distance_to_edge_feet == pytest.approx(expected * FT, abs=0.2 * FT)
        else:
            assert membership.fences == ()
            (item,) = membership.near_fences
            assert item.distance_feet == pytest.approx(expected * FT, abs=0.2 * FT)
    lon, lat = offset(*centre, 37, 350)
    membership = evaluate(index, lon, lat)
    assert membership.fences == () and membership.near_fences == ()


def test_narrow_fence_reports_edge_distance_everywhere_inside():
    # About 85 m (280 ft) wide: shrinking by the 300 ft margin on each side leaves nothing.
    strip = {
        "type": "Polygon",
        "coordinates": [[[-105.0, 39.7], [-104.999, 39.7], [-104.999, 39.71], [-105.0, 39.71], [-105.0, 39.7]]],
    }
    index = build_index([fence_row(strip)], version="v")
    (inside,) = evaluate(index, -104.9995, 39.705).fences
    assert inside.distance_to_edge_feet == pytest.approx(42.8 * FT, abs=1 * FT)


def test_multipolygon_and_overlapping_fences():
    left = [[-105.0, 39.0], [-104.9, 39.0], [-104.9, 39.1], [-105.0, 39.1], [-105.0, 39.0]]
    right = [[-104.8, 39.0], [-104.7, 39.0], [-104.7, 39.1], [-104.8, 39.1], [-104.8, 39.0]]
    multi = fence_row({"type": "MultiPolygon", "coordinates": [[left], [right]]}, name="multi")
    big = fence_row(
        {"type": "Polygon", "coordinates": [[[-106, 38], [-104, 38], [-104, 40], [-106, 40], [-106, 38]]]},
        name="big",
    )
    index = build_index([multi, big], version="v")
    assert sorted(i.fence.name for i in evaluate(index, -104.75, 39.05).fences) == ["big", "multi"]
    assert [i.fence.name for i in evaluate(index, -104.85, 39.05).fences] == ["big"]


def test_unbuildable_fences_are_skipped_not_fatal(caplog):
    good = fence_row(C_LOT, name="good")
    line = fence_row({"type": "LineString", "coordinates": [[-105, 39], [-104, 40]]}, name="line")
    unknown = fence_row(C_LOT, shape_type="hexagon")
    with caplog.at_level(logging.ERROR):
        index = build_index([line, good, unknown], version="v")
    assert len(index) == 1 and index.skipped == 2
    assert "Skipping geofence" in caplog.text
    assert [i.fence.name for i in evaluate(index, -104.9835, 39.7415).fences] == ["good"]


def test_empty_catalog_evaluates_to_nothing():
    index = build_index([], version="empty")
    membership = evaluate(index, -104.98, 39.74)
    assert membership.fences == () and membership.near_fences == ()


# --- events -----------------------------------------------------------------


OBSERVED_AT = 1_764_850_000_000


def telemetry(fields=None, **overrides):
    """A version 2 tuvok-telemetry message; `fields` holds bare values."""
    fields = {"coordinates": {"latitude": 39.7415, "longitude": -104.9835}} if fields is None else fields
    body = {
        "version": 2,
        "event_id": str(uuid.uuid4()),
        "mode": "delta",
        "vehicle_id": str(uuid.uuid4()),
        "vin": "1FTTEST",
        "published_at": 1_764_850_000_100,
        "fields": {
            name: {"value": value, "error": None, "algorithm": "passthrough@1", "observed_at": OBSERVED_AT}
            for name, value in fields.items()
        },
    }
    body.update(overrides)
    return json.dumps(body).encode()


def telemetry_v1(fields=None):
    """The same message in version 1, still accepted during the rollout."""
    fields = {"coordinates": {"latitude": 39.7415, "longitude": -104.9835}} if fields is None else fields
    source = {
        "device_id": str(uuid.uuid4()),
        "observed_at": OBSERVED_AT,
        "integration_id": str(uuid.uuid4()),
        "integration_device_id": "imei-1",
    }
    body = {
        "version": 1,
        "event_id": str(uuid.uuid4()),
        "mode": "delta",
        "vehicle_id": str(uuid.uuid4()),
        "vin": "1FTTEST",
        "published_at": 1_764_850_000_100,
        "fields": fields,
        "sources": {name: source for name in fields},
    }
    return json.dumps(body).encode()


@pytest.mark.parametrize("make", [telemetry, telemetry_v1], ids=["v2", "v1"])
def test_parse_point_reads_coordinates_and_context(make):
    point = parse_point(make())
    assert (point.latitude, point.longitude) == (39.7415, -104.9835)
    assert point.vin == "1FTTEST"
    assert point.observed_at == OBSERVED_AT


def test_parse_point_uses_the_coordinates_observation_time():
    data = json.loads(telemetry(fields={"coordinates": {"latitude": 39.7415, "longitude": -104.9835}, "speed": 10}))
    data["fields"]["speed"]["observed_at"] = OBSERVED_AT + 5_000
    assert parse_point(json.dumps(data).encode()).observed_at == OBSERVED_AT


@pytest.mark.parametrize(
    "data",
    [
        b"not json",
        telemetry(fields={"speed": 10}),
        telemetry(fields={"coordinates": {"latitude": 91, "longitude": 0}}),
        telemetry(fields={"coordinates": {"latitude": True, "longitude": 0}}),
        telemetry(fields={"coordinates": {"latitude": "39", "longitude": 0}}),
        telemetry(fields={"coordinates": [39.7, -104.9]}),
        telemetry(fields={"coordinates": {"latitude": 39.7, "longitude": float("nan")}}),
        telemetry(version=3),
        b"[]",
    ],
)
def test_parse_point_rejects_messages_without_valid_coordinates(data):
    assert parse_point(data) is None


def test_membership_event_shape_and_attributes(lot_index):
    point = parse_point(telemetry())
    lon, lat = offset(-104.9850, 39.7400, 180, 50)
    data, attributes = membership_event(
        point,
        lot_index.evaluate(point.latitude, point.longitude),
        catalog_version="v1",
        margin_feet=300.0,
        published_at=1_764_850_000_500,
    )
    event = json.loads(data)
    assert event["event_id"] == str(event_id_for(point.telemetry_event_id, "v1"))
    assert event["telemetry_event_id"] == str(point.telemetry_event_id)
    assert event["version"] == 2
    assert event["observed_at"] == OBSERVED_AT
    assert "source" not in event
    assert event["coordinates"] == {"latitude": 39.7415, "longitude": -104.9835}
    assert event["catalog_version"] == "v1"
    assert event["margin_feet"] == 300.0
    (fence,) = event["fences"]
    assert fence["name"] == "Lot A" and fence["client_id"] == "123"
    assert fence["distance_to_edge_feet"] is None
    assert event["near_fences"] == []
    assert attributes == {
        "event_type": EVENT_TYPE,
        "schema_version": "2",
        "vehicle_id": str(point.vehicle_id),
        "vin": "1FTTEST",
        "catalog_version": "v1",
        "has_fences": "1",
    }

    empty_data, empty_attributes = membership_event(
        point,
        lot_index.evaluate(lat, lon),
        catalog_version="v1",
        margin_feet=300.0,
        published_at=1,
    )
    assert json.loads(empty_data)["fences"] == []
    assert "has_fences" not in empty_attributes
    assert empty_attributes["has_near_fences"] == "1"


def test_event_id_is_stable_per_telemetry_event_and_catalog():
    telemetry_id = uuid.uuid4()
    assert event_id_for(telemetry_id, "v1") == event_id_for(telemetry_id, "v1")
    assert event_id_for(telemetry_id, "v1") != event_id_for(telemetry_id, "v2")


# --- calculator ---------------------------------------------------------------


class FakeMessage:
    def __init__(self, data, message_id="m1"):
        self.data = data
        self.attributes = {"has_coordinates": "1"}
        self.message_id = message_id
        self.acked = False
        self.nacked = False

    def ack(self):
        self.acked = True

    def nack(self):
        self.nacked = True


class FakeCatalog:
    def __init__(self, index):
        self.index = index


def make_calculator(index):
    published = []
    futures = []

    def publish(data, attributes):
        future = Future()
        published.append((json.loads(data), attributes))
        futures.append(future)
        return future

    calculator = GeofenceCalculator(FakeCatalog(index), publish, published_at_factory=lambda: 5)
    return calculator, published, futures


def test_message_is_acked_only_after_its_event_publishes(lot_index):
    calculator, published, futures = make_calculator(lot_index)
    message = FakeMessage(telemetry())
    calculator.handle_message(message)
    assert len(published) == 1 and not message.acked
    futures[0].set_result("server-id")
    assert message.acked and not message.nacked
    assert calculator.counts() == {"received": 1, "evaluated": 1, "in_fences": 1, "published": 1}


def test_failed_publish_nacks_for_redelivery(lot_index):
    calculator, _, futures = make_calculator(lot_index)
    message = FakeMessage(telemetry())
    calculator.handle_message(message)
    futures[0].set_exception(RuntimeError("topic gone"))
    assert message.nacked and not message.acked
    assert calculator.counts()["publish_failed"] == 1


def test_invalid_message_is_acked_without_publishing(lot_index):
    calculator, published, _ = make_calculator(lot_index)
    message = FakeMessage(b"{}")
    calculator.handle_message(message)
    assert message.acked and published == []
    assert calculator.counts()["invalid"] == 1


def test_outside_every_fence_still_publishes(lot_index):
    calculator, published, _ = make_calculator(lot_index)
    calculator.handle_message(
        FakeMessage(telemetry(fields={"coordinates": {"latitude": 39.0, "longitude": -100.0}}))
    )
    ((event, attributes),) = published
    assert event["fences"] == [] and event["near_fences"] == []
    assert "has_fences" not in attributes
    assert "in_fences" not in calculator.counts()


def test_unexpected_error_nacks(lot_index):
    calculator, _, _ = make_calculator(None)
    message = FakeMessage(telemetry())
    calculator.handle_message(message)
    assert message.nacked and calculator.counts()["errors"] == 1


class FakeSubscriber:
    """Records each stream's settings; `deliver` runs a message through one."""

    def __init__(self):
        self.streams = []

    def subscribe(self, subscription, callback, flow_control, scheduler):
        future = Future()
        self.streams.append((future, callback, flow_control, scheduler))
        return future

    def deliver(self, stream, message):
        _, callback, _, scheduler = self.streams[stream]
        scheduler.schedule(callback, message)


class RecordingCalculator:
    """Notes which thread handles each message, and any overlap."""

    def __init__(self):
        self.threads = set()
        self.handled = threading.Semaphore(0)
        self.overlapped = False
        self._busy = threading.Lock()

    def handle_message(self, message):
        if not self._busy.acquire(blocking=False):
            self.overlapped = True
            return
        try:
            self.threads.add(threading.get_ident())
            threading.Event().wait(0.002)
        finally:
            self._busy.release()
            self.handled.release()


def test_listener_streams_share_one_evaluation_thread():
    subscriber, calculator = FakeSubscriber(), RecordingCalculator()
    listener = CalculatorListener(
        subscriber, "subscription", calculator, streams=4, max_messages=1000
    )
    assert not listener.running
    listener.start()
    listener.start()  # already started: no more streams
    assert listener.running
    assert len(subscriber.streams) == 4
    # The limit is for all streams together.
    assert {stream[2].max_messages for stream in subscriber.streams} == {250}

    for number in range(20):
        subscriber.deliver(number % 4, object())
    for _ in range(20):
        assert calculator.handled.acquire(timeout=5)
    assert len(calculator.threads) == 1
    assert not calculator.overlapped

    # The client shuts a stream's scheduler down when that stream ends. The
    # others must keep working, and the loss must show in /health.
    subscriber.streams[0][3].shutdown()
    subscriber.streams[0][0].set_exception(RuntimeError("stream ended"))
    subscriber.deliver(1, object())
    assert calculator.handled.acquire(timeout=5)
    assert not listener.running

    asyncio.run(listener.stop())
    assert all(stream[0].done() for stream in subscriber.streams)
    assert not listener.running


def test_listener_needs_a_stream():
    with pytest.raises(ValueError, match="streams"):
        CalculatorListener(FakeSubscriber(), "subscription", None, streams=0)


def test_report_warns_then_errors_on_publish_failures(lot_index, caplog):
    calculator, _, futures = make_calculator(lot_index)
    for _ in range(2):
        calculator.handle_message(FakeMessage(telemetry()))
    futures[0].set_result("ok")
    futures[1].set_exception(RuntimeError("x"))
    calculator.handle_message(FakeMessage(b"{}"))
    with caplog.at_level(logging.WARNING):
        calculator.report()
    assert any("1 of 2 membership events failed" in r.getMessage() and r.levelname == "WARNING" for r in caplog.records)
    assert any("no valid coordinates" in r.getMessage() for r in caplog.records)
    caplog.clear()

    calculator.handle_message(FakeMessage(telemetry()))
    futures[2].set_exception(RuntimeError("x"))
    with caplog.at_level(logging.WARNING):
        calculator.report()
    assert [r.levelname for r in caplog.records] == ["ERROR"]
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        calculator.report()
    assert caplog.records == []


# --- catalog store ------------------------------------------------------------


def test_catalog_refresh_reloads_only_when_version_changes():
    async def scenario():
        store = CatalogStore(MagicMock(), margin_feet=300.0, clock=lambda: 10.0)
        versions = iter(["v1", "v1", "v2"])
        loads = []

        async def current_version():
            return next(versions)

        async def load():
            version = f"v{len(loads) + 1}"
            loads.append(version)
            store.index = build_index([], version=version)
            return store.index

        store.current_version = current_version
        store.load = load
        assert await store.refresh() is True
        assert await store.refresh() is False
        assert await store.refresh() is True
        assert loads == ["v1", "v2"]
        assert store.health()["version"] == "v2"

    asyncio.run(scenario())


def test_catalog_refresh_failure_keeps_the_last_index_and_goes_stale(caplog):
    async def scenario():
        now = [100.0]
        store = CatalogStore(MagicMock(), margin_feet=300.0, clock=lambda: now[0])
        store.index = build_index([], version="v1")

        async def broken():
            raise OSError("proxy down")

        store.current_version = broken
        with caplog.at_level(logging.WARNING):
            assert await store.refresh() is False
        assert store.index.version == "v1"
        details = store.health()
        assert details["last_error"] == "OSError: proxy down"
        assert health_status(listener_running=True, catalog=details, stale_after_seconds=300, now=200) == "ok"
        assert health_status(listener_running=True, catalog=details, stale_after_seconds=300, now=400) == "catalog_stale"
        assert health_status(listener_running=False, catalog=details, stale_after_seconds=300, now=200) == "unavailable"

        async def fine():
            return "v1"

        store.current_version = fine
        assert await store.refresh() is False
        assert store.health()["refresh_failing_since"] is None

    asyncio.run(scenario())


def test_catalog_load_reads_version_and_rows_in_one_snapshot():
    async def scenario():
        row = fence_row(C_LOT, name="Lot A")
        connection = MagicMock()
        calls = []

        class Transaction:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *exc):
                return False

        def transaction(**kwargs):
            calls.append(kwargs)
            return Transaction()

        async def fetchval(sql):
            return "abc"

        async def fetch(sql):
            assert "WHERE active" in sql
            return [row]

        connection.transaction = transaction
        connection.fetchval = fetchval
        connection.fetch = fetch

        class Acquire:
            async def __aenter__(self):
                return connection

            async def __aexit__(self, *exc):
                return False

        pool = MagicMock()
        pool.acquire = lambda: Acquire()
        store = CatalogStore(pool, margin_feet=300.0, clock=lambda: 1.0)
        index = await store.load()
        assert calls == [{"isolation": "repeatable_read", "readonly": True}]
        assert index.version == "abc" and len(index) == 1
        assert store.health()["loaded_at"] == 1.0

    asyncio.run(scenario())


def test_ensure_subscription_names_the_calculator_setting_on_filter_mismatch():
    from google.api_core.exceptions import AlreadyExists

    subscriber = MagicMock()
    subscriber.create_subscription.side_effect = AlreadyExists("exists")
    subscriber.get_subscription.return_value = MagicMock(topic="projects/p/topics/t", filter="other")
    with pytest.raises(RuntimeError, match="GEOFENCE_CALCULATOR_SUBSCRIPTION"):
        ensure_subscription(subscriber, "projects/p/subscriptions/s", "projects/p/topics/t", "attributes:has_coordinates")


def test_margin_is_set_in_feet():
    # 120 m outside: beyond the default 300 ft margin, within a 500 ft one.
    lon, lat = offset(-104.9850, 39.7400, 180, 120)
    assert evaluate(build_index([fence_row(C_LOT)], version="v"), lon, lat).near_fences == ()
    wide = build_index([fence_row(C_LOT)], version="v", margin_feet=500)
    (near,) = evaluate(wide, lon, lat).near_fences
    assert near.distance_feet == pytest.approx(120 * FT, abs=0.5)
    assert wide.margin_feet == 500
