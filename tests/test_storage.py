"""Opt-in PostgreSQL tests, isolated in randomly named schemas."""

import asyncio
import os
from uuid import uuid4

import asyncpg
import pytest
from tuvok_shared.database.database import init_connection

from app.database.database import initialize_schema
from app.repositories.geofences import GeofenceRepository

POLYGON = "POLYGON((-84 33,-83 33,-83 34,-84 34,-84 33))"


@pytest.fixture
def database():
    if os.getenv("GEOFENCING_TEST_DATABASE") != "1":
        pytest.skip("Set GEOFENCING_TEST_DATABASE=1 and explicit DB_* settings")

    def run(scenario):
        async def exercise():
            settings = {
                "host": os.environ["DB_HOST"],
                "port": int(os.getenv("DB_PORT", "5432")),
                "database": os.environ["DB_NAME"],
                "user": os.environ["DB_USER"],
                "password": os.environ["DB_PASSWORD"],
                "timeout": 15,
            }
            admin = await asyncpg.connect(**settings)
            schema = "test_geofencing_" + uuid4().hex
            pool = None
            created = False
            try:
                if not await admin.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname='postgis')"
                ):
                    pytest.skip("Start the application once to enable PostGIS")
                await admin.execute(f'CREATE SCHEMA "{schema}"')
                created = True
                pool = await asyncpg.create_pool(
                    **settings,
                    min_size=1,
                    max_size=4,
                    init=init_connection,
                    server_settings={"search_path": f'"{schema}", public'},
                )
                await initialize_schema(pool)
                await scenario(pool)
            finally:
                if pool is not None:
                    await pool.close()
                if created:
                    await admin.execute(f'DROP SCHEMA "{schema}" CASCADE')
                await admin.close()

        return asyncio.run(exercise())

    return run


async def insert_polygon(pool, **overrides):
    values = {
        "name": "Atlanta",
        "category": "client",
        "client_id": "carter-client-17",
        "shape_type": "polygon",
        "wkt": POLYGON,
        "radius": None,
    } | overrides
    return await pool.fetchval(
        """INSERT INTO geofences
               (name, category, client_id, shape_type, geom, radius_meters)
           VALUES ($1, $2, $3, $4, ST_GeomFromText($5, 4326), $6)
           RETURNING id""",
        values["name"], values["category"], values["client_id"],
        values["shape_type"], values["wkt"], values["radius"],
    )


def test_catalog_supports_both_shapes_and_filters_retired_fences(database):
    async def scenario(pool):
        polygon_id = await insert_polygon(pool)
        circle_id = await insert_polygon(
            pool, name="Shop", category="operational", client_id=None,
            shape_type="circle", wkt="POINT(-84 33)", radius=200.0,
        )
        repository = GeofenceRepository(pool)
        rows = {row["id"]: row for row in await repository.list_active()}
        assert set(rows) == {polygon_id, circle_id}
        assert rows[polygon_id]["geometry"]["type"] == "Polygon"
        assert rows[circle_id]["geometry"] == {
            "type": "Point", "coordinates": [-84, 33]
        }
        assert rows[circle_id]["radius_meters"] == 200
        await pool.execute("UPDATE geofences SET active=FALSE WHERE id=$1", polygon_id)
        assert [row["id"] for row in await repository.list_active()] == [circle_id]
        assert not (await repository.get(polygon_id))["active"]
        assert await repository.get(uuid4()) is None

    database(scenario)


def test_direct_sql_edits_record_history_and_preserve_creation_metadata(database):
    async def scenario(pool):
        fence_id = await insert_polygon(pool)
        repository = GeofenceRepository(pool)
        before = await repository.get(fence_id)
        await pool.execute(
            """UPDATE geofences SET name='Renamed', revision=999,
                      created_at='2000-01-01', created_by='forged', updated_by='forged'
               WHERE id=$1""", fence_id,
        )
        after = await repository.get(fence_id)
        assert after["revision"] == 2
        assert after["created_at"] == before["created_at"]
        assert after["created_by"] == before["created_by"]
        assert after["updated_by"] == before["updated_by"]
        history = await repository.list_revisions(fence_id)
        assert [row["revision"] for row in history] == [1, 2]
        assert [row["definition"]["name"] for row in history] == ["Atlanta", "Renamed"]
        assert history[0]["definition"]["geometry"]["type"] == "Polygon"
        assert "geom" not in history[0]["definition"]
        with pytest.raises(asyncpg.ForeignKeyViolationError):
            await pool.execute("DELETE FROM geofences WHERE id=$1", fence_id)

    database(scenario)


def test_repeated_and_concurrent_initialization_preserves_data(database):
    async def scenario(pool):
        fence_id = await insert_polygon(pool)
        await asyncio.gather(initialize_schema(pool), initialize_schema(pool))
        repository = GeofenceRepository(pool)
        assert (await repository.get(fence_id))["revision"] == 1
        assert len(await repository.list_revisions(fence_id)) == 1
        await pool.execute("UPDATE geofences SET name='Updated' WHERE id=$1", fence_id)
        assert (await repository.get(fence_id))["revision"] == 2
        assert len(await repository.list_revisions(fence_id)) == 2

    database(scenario)


def test_invalid_fence_definitions_are_rejected_by_postgres(database):
    async def scenario(pool):
        invalid = [
            {"name": " "},
            {"client_id": None},
            {"client_id": " "},
            {"category": "unknown"},
            {"wkt": "POINT(-84 33)"},
            {"wkt": "POLYGON EMPTY"},
            {"wkt": "POLYGON((0 0,1 1,1 0,0 1,0 0))"},
            {"wkt": "POLYGON((181 0,182 0,182 1,181 1,181 0))"},
            {"radius": 100},
        ]
        invalid += [
            {"shape_type": "circle", "wkt": "POINT(-84 33)", "radius": radius}
            for radius in (None, 0, -1, float("inf"), float("nan"))
        ]
        for changes in invalid:
            with pytest.raises(asyncpg.CheckViolationError):
                await insert_polygon(pool, **changes)
        assert await pool.fetchval("SELECT count(*) FROM geofences") == 0
        assert await pool.fetchval("SELECT count(*) FROM geofence_revisions") == 0

    database(scenario)
