from __future__ import annotations

from typing import TYPE_CHECKING

import asyncpg
import redis.asyncio as aioredis

from eventplatform.config import Settings, get_settings

if TYPE_CHECKING:
    from eventplatform.queue.backpressure import BackpressureMonitor

_redis_pool: aioredis.Redis | None = None
_pg_pool: asyncpg.Pool | None = None
_bp_monitor: BackpressureMonitor | None = None


async def init_redis(settings: Settings | None = None) -> aioredis.Redis:
    global _redis_pool
    settings = settings or get_settings()
    _redis_pool = aioredis.from_url(
        settings.redis_url,
        decode_responses=True,
    )
    return _redis_pool


async def close_redis() -> None:
    global _redis_pool
    if _redis_pool:
        await _redis_pool.aclose()
        _redis_pool = None


async def init_pg(settings: Settings | None = None) -> asyncpg.Pool:
    global _pg_pool
    settings = settings or get_settings()
    _pg_pool = await asyncpg.create_pool(
        settings.pg_dsn,
        min_size=settings.pg_pool_min,
        max_size=settings.pg_pool_max,
    )
    return _pg_pool


async def close_pg() -> None:
    global _pg_pool
    if _pg_pool:
        await _pg_pool.close()
        _pg_pool = None


def set_backpressure_monitor(monitor: BackpressureMonitor) -> None:
    global _bp_monitor
    _bp_monitor = monitor


def get_backpressure_monitor() -> BackpressureMonitor:
    assert _bp_monitor is not None, "BackpressureMonitor not initialized"
    return _bp_monitor


def get_redis() -> aioredis.Redis:
    assert _redis_pool is not None, "Redis not initialized. Call init_redis() first."
    return _redis_pool


def get_pg() -> asyncpg.Pool:
    assert _pg_pool is not None, "PostgreSQL not initialized. Call init_pg() first."
    return _pg_pool
