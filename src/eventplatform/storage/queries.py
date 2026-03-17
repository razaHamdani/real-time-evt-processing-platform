from __future__ import annotations

from datetime import datetime
from typing import Any

from eventplatform.storage.pg_client import PgClient

WINDOW_TO_TABLE = {
    "1m": "events_summary_1m",
    "1h": "events_summary_1h",
    "1d": "events_summary_1d",
}

WINDOW_TO_TRUNC = {
    "5m": "minute",  # Query 1m table, re-aggregate by 5-minute buckets
    "15m": "minute",
}


async def query_event_counts(
    pg: PgClient,
    start: datetime,
    end: datetime,
    window: str,
    event_type: str | None = None,
) -> list[dict[str, Any]]:
    """Query pre-aggregated event counts from summary tables."""
    table = WINDOW_TO_TABLE.get(window)

    if table:
        # Direct hit on summary table
        query = f"""
            SELECT window_start, event_type, SUM(event_count) AS count
            FROM {table}
            WHERE window_start >= $1 AND window_start < $2
        """
        params: list[Any] = [start, end]

        if event_type:
            query += " AND event_type = $3"
            params.append(event_type)

        query += " GROUP BY window_start, event_type ORDER BY window_start"
        rows = await pg.fetch(query, *params)

    elif window in ("5m", "15m"):
        # Re-aggregate from 1m table
        minutes = 5 if window == "5m" else 15
        query = f"""
            SELECT
                date_trunc('hour', window_start)
                    + (EXTRACT(minute FROM window_start)::int / {minutes} * {minutes}) * interval '1 minute'
                    AS window_start,
                event_type,
                SUM(event_count) AS count
            FROM events_summary_1m
            WHERE window_start >= $1 AND window_start < $2
        """
        params = [start, end]
        if event_type:
            query += " AND event_type = $3"
            params.append(event_type)
        query += " GROUP BY 1, event_type ORDER BY 1"
        rows = await pg.fetch(query, *params)

    else:
        return []

    return [dict(r) for r in rows]


async def query_unique_users(
    pg: PgClient,
    start: datetime,
    end: datetime,
    window: str,
    event_type: str | None = None,
) -> list[dict[str, Any]]:
    """Query unique user counts from summary tables."""
    table = WINDOW_TO_TABLE.get(window)
    if not table:
        return []

    query = f"""
        SELECT window_start, event_type, SUM(unique_users) AS unique_users
        FROM {table}
        WHERE window_start >= $1 AND window_start < $2
    """
    params: list[Any] = [start, end]
    if event_type:
        query += " AND event_type = $3"
        params.append(event_type)
    query += " GROUP BY window_start, event_type ORDER BY window_start"

    rows = await pg.fetch(query, *params)
    return [dict(r) for r in rows]


async def query_top_events(
    pg: PgClient,
    start: datetime,
    end: datetime,
    limit: int = 10,
) -> list[dict[str, Any]]:
    """Query top event types by count from 1h summary table."""
    rows = await pg.fetch(
        """
        SELECT event_type, SUM(event_count) AS total_count
        FROM events_summary_1h
        WHERE window_start >= $1 AND window_start < $2
        GROUP BY event_type
        ORDER BY total_count DESC
        LIMIT $3
        """,
        start,
        end,
        limit,
    )
    return [dict(r) for r in rows]


async def query_raw_events(
    pg: PgClient,
    user_id: str,
    start: datetime,
    end: datetime,
    limit: int = 100,
    offset: int = 0,
) -> list[dict[str, Any]]:
    """Query raw events for a specific user (always requires time range for partition pruning)."""
    rows = await pg.fetch(
        """
        SELECT event_id, event_type, timestamp, user_id, session_id, properties, metadata
        FROM events_raw
        WHERE user_id = $1 AND timestamp >= $2 AND timestamp < $3
        ORDER BY timestamp DESC
        LIMIT $4 OFFSET $5
        """,
        user_id,
        start,
        end,
        limit,
        offset,
    )
    return [dict(r) for r in rows]
