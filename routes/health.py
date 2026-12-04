from typing import Annotated

import asyncpg
from fastapi import APIRouter, Depends, HTTPException

from app.database.database import get_database_pool

router = APIRouter(tags=["health"])


@router.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/ready")
async def ready(
    pool: Annotated[asyncpg.Pool, Depends(get_database_pool)],
) -> dict[str, str]:
    try:
        await pool.fetchval("SELECT 1", timeout=5)
    except (asyncpg.PostgresError, OSError, TimeoutError):
        raise HTTPException(status_code=503, detail="Database unavailable") from None
    return {"status": "ok"}
