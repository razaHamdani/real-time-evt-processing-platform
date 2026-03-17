from __future__ import annotations

from fastapi import APIRouter, Depends

from eventplatform.api.dependencies import get_pg, get_redis
from eventplatform.models import HealthResponse

router = APIRouter(tags=["health"])


@router.get("/health", response_model=HealthResponse)
async def health_check():
    redis_ok = False
    pg_ok = False

    try:
        redis = get_redis()
        await redis.ping()
        redis_ok = True
    except Exception:
        pass

    try:
        pg = get_pg()
        async with pg.acquire() as conn:
            await conn.fetchval("SELECT 1")
        pg_ok = True
    except Exception:
        pass

    status = "healthy" if (redis_ok and pg_ok) else "degraded"
    return HealthResponse(status=status, redis=redis_ok, postgres=pg_ok)
