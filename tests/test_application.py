import asyncio
from unittest.mock import AsyncMock

import asyncpg
import pytest
from httpx import ASGITransport, AsyncClient

import app.database.database as database_module
from app.database.database import database_lifespan, get_database_pool
from main import create_app


def test_health_and_readiness():
    async def scenario():
        app = create_app()
        pool = AsyncMock()

        async def database_pool():
            return pool

        app.dependency_overrides[get_database_pool] = database_pool
        async with AsyncClient(
            transport=ASGITransport(app), base_url="http://test"
        ) as client:
            response = await client.get("/health")
            assert response.status_code == 200
            assert response.json() == {"status": "ok"}
            response = await client.get("/ready")
            assert response.status_code == 200
            pool.fetchval.assert_awaited_once_with("SELECT 1", timeout=5)

            pool.fetchval.side_effect = asyncpg.CannotConnectNowError("private detail")
            response = await client.get("/ready")
            assert response.status_code == 503
            assert response.json() == {"detail": "Database unavailable"}

            pool.fetchval.side_effect = TimeoutError()
            assert (await client.get("/ready")).status_code == 503

    asyncio.run(scenario())


def test_schema_failure_closes_database_and_prevents_startup(monkeypatch):
    async def scenario():
        database = AsyncMock()
        monkeypatch.setattr(database_module, "Database", lambda: database)
        monkeypatch.setattr(
            database_module,
            "initialize_schema",
            AsyncMock(side_effect=RuntimeError("schema failed")),
        )
        app = create_app()
        with pytest.raises(RuntimeError, match="schema failed"):
            async with database_lifespan(app):
                pytest.fail("Startup must not complete after schema failure")
        database.disconnect.assert_awaited_once()
        assert app.state.db_pool is None

    asyncio.run(scenario())


def test_application_lifespan_initializes_repository_and_closes_pool(monkeypatch):
    async def scenario():
        database = AsyncMock()
        monkeypatch.setattr(database_module, "Database", lambda: database)
        initialize = AsyncMock()
        monkeypatch.setattr(database_module, "initialize_schema", initialize)
        app = create_app()
        async with app.router.lifespan_context(app):
            assert app.state.db_pool is database.pool
            assert app.state.geofences is not None
            initialize.assert_awaited_once_with(database.pool)
            database.disconnect.assert_not_awaited()
        database.disconnect.assert_awaited_once()
        assert app.state.db_pool is None

    asyncio.run(scenario())
