from __future__ import annotations

from typing import Any

import asyncpg

from eventplatform.config import Settings
from eventplatform.utils.logging import get_logger

logger = get_logger(__name__)


class PgClient:
    """Thin wrapper around an asyncpg connection pool."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    @classmethod
    async def create(cls, settings: Settings) -> PgClient:
        pool = await asyncpg.create_pool(
            settings.pg_dsn,
            min_size=settings.pg_pool_min,
            max_size=settings.pg_pool_max,
        )
        return cls(pool)

    @property
    def pool(self) -> asyncpg.Pool:
        return self._pool

    async def copy_and_flush(self, rows: list[tuple]) -> int:
        """COPY rows via a temp table and INSERT into events_raw with dedup.

        Uses a per-connection temp table -- no shared state between workers.
        """
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute("""
                    CREATE TEMP TABLE IF NOT EXISTS _staging (
                        LIKE events_raw INCLUDING DEFAULTS
                    ) ON COMMIT DELETE ROWS
                """)
                await conn.copy_records_to_table(
                    "_staging",
                    records=rows,
                    columns=[
                        "event_id",
                        "event_type",
                        "timestamp",
                        "user_id",
                        "session_id",
                        "properties",
                        "metadata",
                        "inserted_at",
                    ],
                )
                result = await conn.execute("""
                    INSERT INTO events_raw (
                        event_id, event_type, timestamp, user_id,
                        session_id, properties, metadata, inserted_at
                    )
                    SELECT event_id, event_type, timestamp, user_id,
                           session_id, properties, metadata, inserted_at
                    FROM _staging
                    ON CONFLICT (event_id, timestamp) DO NOTHING
                """)
        count = int(result.split()[-1]) if result else 0
        return count

    async def upsert_summary(
        self,
        table: str,
        window_start: Any,
        event_type: str,
        event_count: int,
        unique_users: int,
        properties_sum: float,
    ) -> None:
        """UPSERT a single aggregation row into a summary table."""
        async with self._pool.acquire() as conn:
            await conn.execute(
                f"""
                INSERT INTO {table} (window_start, event_type, event_count, unique_users, properties_sum)
                VALUES ($1, $2, $3, $4, $5)
                ON CONFLICT (window_start, event_type) DO UPDATE SET
                    event_count = {table}.event_count + EXCLUDED.event_count,
                    unique_users = GREATEST({table}.unique_users, EXCLUDED.unique_users),
                    properties_sum = {table}.properties_sum + EXCLUDED.properties_sum
                """,
                window_start,
                event_type,
                event_count,
                unique_users,
                properties_sum,
            )

    async def execute(self, query: str, *args: Any) -> str:
        async with self._pool.acquire() as conn:
            return await conn.execute(query, *args)

    async def fetch(self, query: str, *args: Any) -> list[asyncpg.Record]:
        async with self._pool.acquire() as conn:
            return await conn.fetch(query, *args)

    async def fetchval(self, query: str, *args: Any) -> Any:
        async with self._pool.acquire() as conn:
            return await conn.fetchval(query, *args)

    async def close(self) -> None:
        await self._pool.close()
