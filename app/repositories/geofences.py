from collections.abc import Mapping, Sequence
from typing import Any
from uuid import UUID

import asyncpg

SELECT_FENCES = """
SELECT id, name, description, category, client_id, shape_type,
       ST_AsGeoJSON(geom, 17)::jsonb AS geometry, radius_meters,
       active, revision, created_at, updated_at, created_by, updated_by
FROM geofences
"""


class GeofenceRepository:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def list_active(self) -> Sequence[Mapping[str, Any]]:
        """Read the active catalog for building a lookup index."""
        return await self._pool.fetch(SELECT_FENCES + " WHERE active ORDER BY id")

    async def get(self, fence_id: UUID) -> Mapping[str, Any] | None:
        return await self._pool.fetchrow(SELECT_FENCES + " WHERE id = $1", fence_id)

    async def list_revisions(
        self, fence_id: UUID
    ) -> Sequence[Mapping[str, Any]]:
        return await self._pool.fetch(
            "SELECT fence_id, revision, definition, recorded_at, recorded_by "
            "FROM geofence_revisions WHERE fence_id = $1 ORDER BY revision",
            fence_id,
        )
