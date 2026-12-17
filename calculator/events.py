"""Reading tuvok-telemetry coordinates and writing geofence membership events.

The calculator publishes one `vehicle.geofence.membership` event to
`TUVOK_GEOFENCE_TOPIC` for every telemetry message with valid coordinates,
including messages inside no fence: an empty `fences` list is how a consumer
sees a vehicle leave its last fence.

* `fences`: every fence containing the coordinates (edges count as inside).
  `distance_to_edge_feet` is filled in only within `margin_feet` of the
  edge, otherwise null.
* `near_fences`: fences the coordinates are outside of, but within
  `margin_feet` of, with the distance to their edge in feet. They exist only so a
  consumer can ignore GPS jitter at boundaries; "is the vehicle in fence X" is
  answered by `fences` alone.
* `catalog_version` identifies the set of active fences and revisions used,
  so a consumer can tell a vehicle moving from a fence being edited or retired.
* `observed_at` is when the coordinates were observed. Version 2 telemetry
  carries no devices, so neither does the event (version 1 had `source`).

`event_id` is derived from the telemetry event and catalog version, so a
redelivered telemetry message evaluated against the same catalog produces the
same `event_id`. The topic is internal: one event can list several clients'
fences, so it carries no `aud_<client>` audience attributes.
"""

from __future__ import annotations

import math
import time
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field
from tuvok_shared.models.telemetry import parse_vehicle_telemetry

from calculator.catalog import Membership

EVENT_TYPE = "vehicle.geofence.membership"
# Fixed namespace for deterministic event ids; never change it.
EVENT_ID_NAMESPACE = UUID("6f0c2a51-8d3e-4b7a-9f15-2c4e8a7d9b60")


@dataclass(frozen=True)
class Point:
    """One telemetry message's coordinates, with what its event needs."""

    latitude: float
    longitude: float
    telemetry_event_id: UUID
    vehicle_id: UUID
    vin: str
    observed_at: int


def parse_point(data: bytes, attributes: Mapping[str, str] | None = None) -> Point | None:
    """The coordinates of a telemetry message, or None if it has no valid pair.

    Reads version 2 telemetry, and version 1 as version 2.
    """
    try:
        telemetry = parse_vehicle_telemetry(data)
    except ValueError:  # includes ValidationError
        return None
    field = telemetry.fields.get("coordinates")
    if field is None:
        return None
    coordinates = field.value
    if not isinstance(coordinates, dict):
        return None
    latitude = coordinates.get("latitude")
    longitude = coordinates.get("longitude")
    for value in (latitude, longitude):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return None
        if not math.isfinite(value):
            return None
    if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
        return None
    return Point(
        latitude=float(latitude),
        longitude=float(longitude),
        telemetry_event_id=telemetry.event_id,
        vehicle_id=telemetry.vehicle_id,
        vin=telemetry.vin,
        observed_at=field.observed_at,
    )


class Coordinates(BaseModel):
    model_config = ConfigDict(frozen=True)

    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)


class FenceInside(BaseModel):
    model_config = ConfigDict(frozen=True)

    fence_id: UUID
    name: str
    category: str
    client_id: str | None
    revision: int
    distance_to_edge_feet: float | None


class FenceNear(BaseModel):
    model_config = ConfigDict(frozen=True)

    fence_id: UUID
    name: str
    category: str
    client_id: str | None
    revision: int
    distance_feet: float


class GeofenceMembership(BaseModel):
    """Which fences a vehicle's coordinates were in at one moment."""

    model_config = ConfigDict(frozen=True)

    version: Literal[2] = 2
    event_id: UUID
    # The tuvok-telemetry event that carried these coordinates.
    telemetry_event_id: UUID
    vehicle_id: UUID
    vin: str = Field(min_length=1)
    observed_at: int = Field(ge=0)
    published_at: int = Field(ge=0)
    coordinates: Coordinates
    catalog_version: str
    margin_feet: float
    fences: tuple[FenceInside, ...]
    near_fences: tuple[FenceNear, ...]


def unix_time_milliseconds() -> int:
    return time.time_ns() // 1_000_000


def event_id_for(telemetry_event_id: UUID, catalog_version: str) -> UUID:
    return uuid.uuid5(EVENT_ID_NAMESPACE, f"{telemetry_event_id}:{catalog_version}")


def membership_event(
    point: Point,
    membership: Membership,
    *,
    catalog_version: str,
    margin_feet: float,
    published_at: int,
) -> tuple[bytes, dict[str, str]]:
    """Message data and attributes for one evaluated point."""
    event = GeofenceMembership(
        event_id=event_id_for(point.telemetry_event_id, catalog_version),
        telemetry_event_id=point.telemetry_event_id,
        vehicle_id=point.vehicle_id,
        vin=point.vin,
        observed_at=point.observed_at,
        published_at=published_at,
        coordinates=Coordinates(latitude=point.latitude, longitude=point.longitude),
        catalog_version=catalog_version,
        margin_feet=margin_feet,
        fences=tuple(
            FenceInside(
                fence_id=item.fence.fence_id,
                name=item.fence.name,
                category=item.fence.category,
                client_id=item.fence.client_id,
                revision=item.fence.revision,
                distance_to_edge_feet=item.distance_to_edge_feet,
            )
            for item in membership.fences
        ),
        near_fences=tuple(
            FenceNear(
                fence_id=item.fence.fence_id,
                name=item.fence.name,
                category=item.fence.category,
                client_id=item.fence.client_id,
                revision=item.fence.revision,
                distance_feet=item.distance_feet,
            )
            for item in membership.near_fences
        ),
    )
    attributes = {
        "event_type": EVENT_TYPE,
        "schema_version": str(event.version),
        "vehicle_id": str(event.vehicle_id),
        "vin": event.vin,
        "catalog_version": catalog_version,
    }
    if event.fences:
        attributes["has_fences"] = "1"
    if event.near_fences:
        attributes["has_near_fences"] = "1"
    return event.model_dump_json().encode("utf-8"), attributes
