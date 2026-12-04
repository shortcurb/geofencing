"""The active fence catalog as an in-memory index for point lookups.

Each fence keeps two representations, built once per catalog load:

* **Longitude/latitude**, exactly as stored in PostGIS. Whether a point is
  inside is decided here, so answers match `ST_Intersects` on the table: edges
  are straight lines in longitude/latitude and a point on the edge is inside.
* **Meters**, in an azimuthal equidistant projection centred on the fence.
  Distances to the edge and the inner/outer margin shapes are computed here,
  then reported in feet (Tuvok publishes imperial units).
  Edges are densified first so long straight edges (state lines) keep their
  shape when projected.

A point is only measured when it lies in the band between the fence shrunk by
the margin and the fence grown by the margin. Deep inside reports no distance;
farther outside leaves the fence out entirely. Fences narrower than twice the
margin shrink to nothing, which makes every inside point "near the edge".

Circles are a centre and a radius in feet; distance from the centre in their
own projection is the geodesic distance, so no polygon approximation is used.
"""

from __future__ import annotations

import logging
import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any
from uuid import UUID

import numpy as np
import shapely
from pyproj import CRS, Transformer
from shapely.geometry import shape
from shapely.geometry.base import BaseGeometry

log = logging.getLogger(__name__)

DEFAULT_MARGIN_FEET = 300.0
FEET_PER_METER = 1 / 0.3048
# Longest edge, in degrees, kept straight when projecting (about 1 km).
DENSIFY_DEGREES = 0.01
# Meters per degree of latitude, rounded down so search boxes err large.
METERS_PER_DEGREE = 110_000.0
DISTANCE_DECIMALS = 1


@dataclass(frozen=True)
class FenceInfo:
    """What a membership event says about a fence."""

    fence_id: UUID
    name: str
    category: str
    client_id: str | None
    revision: int


@dataclass(frozen=True)
class Inside:
    fence: FenceInfo
    # Feet to the nearest edge; None when deeper than the margin.
    distance_to_edge_feet: float | None


@dataclass(frozen=True)
class Near:
    fence: FenceInfo
    # Feet outside the nearest edge, within the margin.
    distance_feet: float


@dataclass(frozen=True)
class Membership:
    fences: tuple[Inside, ...]
    near_fences: tuple[Near, ...]


class _PolygonFence:
    def __init__(self, info: FenceInfo, geometry: BaseGeometry, margin: float):
        if geometry.geom_type not in ("Polygon", "MultiPolygon"):
            raise ValueError(f"polygon fence has {geometry.geom_type} geometry")
        if geometry.is_empty or not geometry.is_valid:
            raise ValueError("polygon fence geometry is empty or invalid")
        self.info = info
        self.lonlat = geometry
        shapely.prepare(self.lonlat)

        centre = geometry.centroid
        self._to_meters = Transformer.from_crs(
            CRS.from_epsg(4326), _local_crs(centre.y, centre.x), always_xy=True
        )
        meters = shapely.transform(
            shapely.segmentize(geometry, DENSIFY_DEGREES), self._project_array
        )
        self.boundary = meters.boundary
        self.inner = meters.buffer(-margin)
        self.outer = meters.buffer(margin)
        for part in (self.boundary, self.inner, self.outer):
            shapely.prepare(part)

        min_lon, min_lat, max_lon, max_lat = geometry.bounds
        self.search_box = _expanded_box(min_lon, min_lat, max_lon, max_lat, margin)

    def _project_array(self, coordinates: np.ndarray) -> np.ndarray:
        x, y = self._to_meters.transform(coordinates[:, 0], coordinates[:, 1])
        return np.column_stack((x, y))

    def evaluate(self, longitude: float, latitude: float) -> Inside | Near | None:
        inside = shapely.intersects_xy(self.lonlat, longitude, latitude)
        x, y = self._to_meters.transform(longitude, latitude)
        if inside:
            if shapely.intersects_xy(self.inner, x, y):
                return Inside(self.info, None)
            return Inside(self.info, self._distance(x, y))
        if not shapely.intersects_xy(self.outer, x, y):
            return None
        return Near(self.info, self._distance(x, y))

    def _distance(self, x: float, y: float) -> float:
        return round(
            float(shapely.distance(self.boundary, shapely.Point(x, y))) * FEET_PER_METER,
            DISTANCE_DECIMALS,
        )


class _CircleFence:
    def __init__(
        self,
        info: FenceInfo,
        geometry: BaseGeometry,
        radius_feet: float,
        margin: float,
    ):
        if geometry.geom_type != "Point" or geometry.is_empty:
            raise ValueError(f"circle fence has {geometry.geom_type} centre")
        if not (math.isfinite(radius_feet) and radius_feet > 0):
            raise ValueError(f"circle fence radius {radius_feet!r} is not positive")
        self.info = info
        # Meters, like the projection.
        self.radius = float(radius_feet) / FEET_PER_METER
        self.margin = margin
        lon, lat = geometry.x, geometry.y
        self._to_meters = Transformer.from_crs(
            CRS.from_epsg(4326), _local_crs(lat, lon), always_xy=True
        )
        reach = self.radius + margin
        self.search_box = _expanded_box(lon, lat, lon, lat, reach)

    def evaluate(self, longitude: float, latitude: float) -> Inside | Near | None:
        x, y = self._to_meters.transform(longitude, latitude)
        from_centre = math.hypot(x, y)
        to_edge = round(
            abs(self.radius - from_centre) * FEET_PER_METER, DISTANCE_DECIMALS
        )
        if from_centre <= self.radius:
            if self.radius - from_centre > self.margin:
                return Inside(self.info, None)
            return Inside(self.info, to_edge)
        if from_centre - self.radius > self.margin:
            return None
        return Near(self.info, to_edge)


def _local_crs(latitude: float, longitude: float) -> CRS:
    return CRS.from_proj4(
        f"+proj=aeqd +lat_0={latitude} +lon_0={longitude} +datum=WGS84 +units=m"
    )


def _expanded_box(
    min_lon: float, min_lat: float, max_lon: float, max_lat: float, meters: float
) -> BaseGeometry:
    """Longitude/latitude box grown by at least `meters` on every side."""
    dlat = meters / METERS_PER_DEGREE
    widest = min(max(abs(min_lat), abs(max_lat)) + dlat, 89.0)
    dlon = dlat / math.cos(math.radians(widest))
    return shapely.box(
        max(min_lon - dlon, -180.0),
        max(min_lat - dlat, -90.0),
        min(max_lon + dlon, 180.0),
        min(max_lat + dlat, 90.0),
    )


class FenceIndex:
    """Every active fence, indexed by its search box."""

    def __init__(
        self,
        fences: Iterable[_PolygonFence | _CircleFence],
        *,
        version: str,
        margin_feet: float,
        skipped: int = 0,
    ) -> None:
        self.fences = tuple(fences)
        self.version = version
        self.margin_feet = margin_feet
        self.skipped = skipped
        self._tree = shapely.STRtree([fence.search_box for fence in self.fences])

    def __len__(self) -> int:
        return len(self.fences)

    def evaluate(self, latitude: float, longitude: float) -> Membership:
        inside: list[Inside] = []
        near: list[Near] = []
        for position in self._tree.query(shapely.Point(longitude, latitude)):
            result = self.fences[int(position)].evaluate(longitude, latitude)
            if isinstance(result, Inside):
                inside.append(result)
            elif isinstance(result, Near):
                near.append(result)
        inside.sort(key=lambda item: str(item.fence.fence_id))
        near.sort(key=lambda item: (item.distance_feet, str(item.fence.fence_id)))
        return Membership(tuple(inside), tuple(near))


def build_index(
    rows: Iterable[Mapping[str, Any]],
    *,
    version: str,
    margin_feet: float = DEFAULT_MARGIN_FEET,
) -> FenceIndex:
    """Index catalog rows (as `GeofenceRepository` selects them).

    A fence that cannot be built is logged and left out rather than stopping
    every other fence from being evaluated.
    """
    if not (math.isfinite(margin_feet) and margin_feet > 0):
        raise ValueError("margin_feet must be a positive number")
    margin_meters = margin_feet / FEET_PER_METER
    fences: list[_PolygonFence | _CircleFence] = []
    skipped = 0
    for row in rows:
        try:
            fences.append(_build_fence(row, margin_meters))
        except Exception as error:
            skipped += 1
            log.error("Skipping geofence %s: %s", row.get("id"), error)
    return FenceIndex(
        fences, version=version, margin_feet=margin_feet, skipped=skipped
    )


def _build_fence(
    row: Mapping[str, Any], margin: float
) -> _PolygonFence | _CircleFence:
    info = FenceInfo(
        fence_id=UUID(str(row["id"])),
        name=row["name"],
        category=row["category"],
        client_id=row["client_id"],
        revision=int(row["revision"]),
    )
    geometry = shape(row["geometry"])
    if row["shape_type"] == "circle":
        return _CircleFence(info, geometry, float(row["radius_feet"]), margin)
    if row["shape_type"] == "polygon":
        return _PolygonFence(info, geometry, margin)
    raise ValueError(f"unknown shape_type {row['shape_type']!r}")
