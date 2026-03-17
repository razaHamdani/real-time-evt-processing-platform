from __future__ import annotations

import asyncio
from datetime import date, timedelta

import redis.asyncio as aioredis

from eventplatform.config import Settings
from eventplatform.storage.pg_client import PgClient
from eventplatform.utils.logging import get_logger

logger = get_logger(__name__)

LEADER_LOCK_KEY = "eventplatform:partition_leader"
LEADER_LOCK_TTL_S = 3600  # 1 hour


async def acquire_leader_lock(redis: aioredis.Redis, worker_name: str) -> bool:
    """Try to become the partition manager leader via Redis SET NX."""
    acquired = await redis.set(
        LEADER_LOCK_KEY,
        worker_name,
        nx=True,
        ex=LEADER_LOCK_TTL_S,
    )
    return bool(acquired)


async def create_future_partitions(pg: PgClient, lookahead_days: int) -> int:
    """Create daily partitions for the next N days if they don't exist."""
    created = 0
    today = date.today()
    for i in range(lookahead_days + 1):
        d = today + timedelta(days=i)
        part_name = f"events_raw_{d.strftime('%Y%m%d')}"
        next_day = d + timedelta(days=1)
        try:
            exists = await pg.fetchval(
                "SELECT 1 FROM pg_class WHERE relname = $1",
                part_name,
            )
            if not exists:
                await pg.execute(
                    f"CREATE TABLE {part_name} PARTITION OF events_raw "
                    f"FOR VALUES FROM ('{d.isoformat()}') TO ('{next_day.isoformat()}')"
                )
                logger.info("partition_created", partition=part_name)
                created += 1
        except Exception:
            logger.exception("partition_create_failed", partition=part_name)
    return created


async def drop_expired_partitions(pg: PgClient, retention_days: int) -> int:
    """Drop daily partitions older than retention_days."""
    dropped = 0
    cutoff = date.today() - timedelta(days=retention_days)

    rows = await pg.fetch(
        """
        SELECT relname FROM pg_class
        WHERE relname LIKE 'events_raw_%'
          AND relkind = 'r'
        ORDER BY relname
        """
    )

    for row in rows:
        part_name = row["relname"]
        # Extract date from partition name: events_raw_YYYYMMDD
        try:
            date_str = part_name.replace("events_raw_", "")
            part_date = date(int(date_str[:4]), int(date_str[4:6]), int(date_str[6:8]))
        except (ValueError, IndexError):
            continue

        if part_date < cutoff:
            try:
                await pg.execute(f"DROP TABLE IF EXISTS {part_name}")
                logger.info("partition_dropped", partition=part_name, age_days=(date.today() - part_date).days)
                dropped += 1
            except Exception:
                logger.exception("partition_drop_failed", partition=part_name)

    return dropped


async def partition_manager_loop(
    pg: PgClient,
    redis: aioredis.Redis,
    settings: Settings,
    worker_name: str,
) -> None:
    """Background loop: runs hourly if this worker holds the leader lock."""
    while True:
        try:
            if await acquire_leader_lock(redis, worker_name):
                created = await create_future_partitions(pg, settings.partition_lookahead_days)
                dropped = await drop_expired_partitions(pg, settings.partition_retention_days)
                logger.info(
                    "partition_maintenance",
                    created=created,
                    dropped=dropped,
                    leader=worker_name,
                )
        except Exception:
            logger.exception("partition_manager_error")

        await asyncio.sleep(3600)  # Run every hour
