from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Request
from tuvok_shared.database.database import Database

from app.database import SCHEMAS


async def initialize_schema(pool: asyncpg.Pool) -> None:
    async with pool.acquire() as connection, connection.transaction():
        # Serialize bootstraps across processes, including the first startup.
        await connection.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended('geofencing.schema', 0))"
        )
        installed = await connection.fetchval(
            "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'postgis')"
        )
        if not installed:
            # Cloud SQL requires an extension-capable account for the first boot.
            await connection.execute("CREATE EXTENSION IF NOT EXISTS postgis")
        for schema in SCHEMAS:
            await connection.execute(schema)


@asynccontextmanager
async def database_lifespan(app: FastAPI) -> AsyncIterator[None]:
    database = Database()
    try:
        await database.connect()
        if database.pool is None:
            raise RuntimeError("PostgreSQL pool creation failed")
        await initialize_schema(database.pool)
        app.state.database = database
        app.state.db_pool = database.pool
        yield
    finally:
        await database.disconnect()
        app.state.db_pool = None


async def get_database_pool(request: Request) -> asyncpg.Pool:
    pool = getattr(request.app.state, "db_pool", None)
    if pool is None:
        raise RuntimeError("The database pool has not been initialized")
    return pool
