from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.database.database import database_lifespan
from app.repositories.geofences import GeofenceRepository
from routes import health


@asynccontextmanager
async def application_lifespan(app: FastAPI) -> AsyncIterator[None]:
    async with database_lifespan(app):
        app.state.geofences = GeofenceRepository(app.state.db_pool)
        yield


def create_app() -> FastAPI:
    app = FastAPI(
        title="Geofencing",
        description="Shared fence definitions and geofencing for Tuvok.",
        version="0.1.0",
        lifespan=application_lifespan,
    )
    app.include_router(health.router)
    return app


app = create_app()
