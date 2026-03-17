from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query

from eventplatform.api.dependencies import get_pg, get_redis
from eventplatform.config import Settings, get_settings
from eventplatform.queue.dlq import read_dlq, replay_dlq
from eventplatform.storage.pg_client import PgClient
from eventplatform.storage.queries import (
    query_event_counts,
    query_raw_events,
    query_top_events,
    query_unique_users,
)

router = APIRouter(prefix="/analytics", tags=["analytics"])
admin_router = APIRouter(prefix="/admin", tags=["admin"])

VALID_WINDOWS = {"1m", "5m", "15m", "1h", "1d"}


def _pg_client(pool=Depends(get_pg)) -> PgClient:
    return PgClient(pool)


def _default_start() -> datetime:
    return datetime.now(timezone.utc) - timedelta(hours=24)


def _default_end() -> datetime:
    return datetime.now(timezone.utc)


@router.get("/events/count")
async def event_counts(
    pg: PgClient = Depends(_pg_client),
    event_type: Optional[str] = None,
    window: str = Query(default="1h", description="Window size: 1m, 5m, 15m, 1h, 1d"),
    start: Optional[datetime] = None,
    end: Optional[datetime] = None,
):
    if window not in VALID_WINDOWS:
        raise HTTPException(400, f"Invalid window. Must be one of: {VALID_WINDOWS}")
    start = start or _default_start()
    end = end or _default_end()
    data = await query_event_counts(pg, start, end, window, event_type)
    return {"window": window, "data": data}


@router.get("/events/unique-users")
async def unique_users(
    pg: PgClient = Depends(_pg_client),
    event_type: Optional[str] = None,
    window: str = Query(default="1h"),
    start: Optional[datetime] = None,
    end: Optional[datetime] = None,
):
    if window not in VALID_WINDOWS:
        raise HTTPException(400, f"Invalid window. Must be one of: {VALID_WINDOWS}")
    start = start or _default_start()
    end = end or _default_end()
    data = await query_unique_users(pg, start, end, window, event_type)
    return {"window": window, "data": data}


@router.get("/events/top")
async def top_events(
    pg: PgClient = Depends(_pg_client),
    limit: int = Query(default=10, ge=1, le=100),
    start: Optional[datetime] = None,
    end: Optional[datetime] = None,
):
    start = start or _default_start()
    end = end or _default_end()
    data = await query_top_events(pg, start, end, limit)
    return {"data": data}


@router.get("/events/raw")
async def raw_events(
    user_id: str,
    pg: PgClient = Depends(_pg_client),
    start: Optional[datetime] = None,
    end: Optional[datetime] = None,
    limit: int = Query(default=100, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
):
    start = start or _default_start()
    end = end or _default_end()
    data = await query_raw_events(pg, user_id, start, end, limit, offset)
    return {"user_id": user_id, "count": len(data), "data": data}


@router.get("/status")
async def system_status(
    redis=Depends(get_redis),
    settings: Settings = Depends(get_settings),
):
    stream_lengths = {}
    for key in settings.all_stream_keys():
        stream_lengths[key] = await redis.xlen(key)

    dlq_length = await redis.xlen(settings.dlq_stream)

    return {
        "stream_lengths": stream_lengths,
        "total_pending": sum(stream_lengths.values()),
        "dlq_length": dlq_length,
        "partitions": settings.stream_partitions,
    }


# --- Admin: DLQ ---


@admin_router.get("/dlq")
async def get_dlq(
    redis=Depends(get_redis),
    settings: Settings = Depends(get_settings),
    limit: int = Query(default=50, ge=1, le=500),
):
    entries = await read_dlq(redis, settings, count=limit)
    return {
        "count": len(entries),
        "entries": [{"id": mid, "fields": fields} for mid, fields in entries],
    }


@admin_router.post("/dlq/replay")
async def replay_dlq_messages(
    redis=Depends(get_redis),
    settings: Settings = Depends(get_settings),
    count: int = Query(default=100, ge=1, le=1000),
):
    replayed = await replay_dlq(redis, settings, count=count)
    return {"replayed": replayed}
