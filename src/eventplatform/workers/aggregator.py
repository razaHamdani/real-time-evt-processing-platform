from __future__ import annotations

import asyncio
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from eventplatform.config import Settings
from eventplatform.storage.pg_client import PgClient
from eventplatform.utils.logging import get_logger

logger = get_logger(__name__)

WINDOW_TABLE_MAP = {
    60: "events_summary_1m",
    3600: "events_summary_1h",
    86400: "events_summary_1d",
}

GRACE_PERIOD_S = 10


@dataclass
class AggregateState:
    count: int = 0
    unique_users: set = field(default_factory=set)
    properties_sum: float = 0.0

    @property
    def unique_users_count(self) -> int:
        return len(self.unique_users)

    def add(self, user_id: str, value: float = 0.0) -> None:
        self.count += 1
        self.unique_users.add(user_id)
        self.properties_sum += value


class WindowedAggregator:
    """Maintains in-memory counters per (event_type, window_start) bucket.

    Flushes closed windows to PostgreSQL summary tables via UPSERT.
    """

    def __init__(self, pg: PgClient, settings: Settings) -> None:
        self._pg = pg
        self._settings = settings
        # {window_seconds: {(event_type, window_start_epoch): AggregateState}}
        self._windows: dict[int, dict[tuple[str, int], AggregateState]] = {
            w: {} for w in settings.aggregation_windows
        }

    def record(self, event_data: dict[str, Any]) -> None:
        """Record an event into all configured window buckets."""
        ts_str = event_data.get("timestamp", "")
        try:
            ts = datetime.fromisoformat(ts_str)
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            epoch = ts.timestamp()
        except (ValueError, TypeError):
            epoch = time.time()

        event_type = event_data.get("event_type", "unknown")
        user_id = event_data.get("user_id", "")
        value = 0.0
        props = event_data.get("properties", {})
        if isinstance(props, dict):
            try:
                value = float(props.get("value", 0))
            except (ValueError, TypeError):
                pass

        for window_secs in self._settings.aggregation_windows:
            window_start = int(epoch // window_secs) * window_secs
            key = (event_type, window_start)
            if key not in self._windows[window_secs]:
                self._windows[window_secs][key] = AggregateState()
            self._windows[window_secs][key].add(user_id, value)

    async def flush_closed_windows(self) -> int:
        """Flush all windows that have closed (past end + grace period)."""
        now = time.time()
        flushed = 0

        for window_secs, buckets in self._windows.items():
            table = WINDOW_TABLE_MAP.get(window_secs)
            if not table:
                continue

            closed_keys = []
            for (event_type, window_start), state in buckets.items():
                window_end = window_start + window_secs
                if now > window_end + GRACE_PERIOD_S:
                    ws_dt: Any
                    if window_secs >= 86400:
                        ws_dt = datetime.fromtimestamp(window_start, tz=timezone.utc).date()
                    else:
                        ws_dt = datetime.fromtimestamp(window_start, tz=timezone.utc)

                    try:
                        await self._pg.upsert_summary(
                            table=table,
                            window_start=ws_dt,
                            event_type=event_type,
                            event_count=state.count,
                            unique_users=state.unique_users_count,
                            properties_sum=state.properties_sum,
                        )
                        flushed += 1
                    except Exception:
                        logger.exception(
                            "aggregation_flush_failed",
                            table=table,
                            event_type=event_type,
                            window_start=window_start,
                        )
                        continue
                    closed_keys.append((event_type, window_start))

            for k in closed_keys:
                del buckets[k]

        if flushed:
            logger.info("aggregation_flushed", windows_flushed=flushed)
        return flushed

    async def flush_loop(self) -> None:
        """Background task: periodically flush closed windows."""
        while True:
            await asyncio.sleep(15)  # Check every 15 seconds
            try:
                await self.flush_closed_windows()
            except Exception:
                logger.exception("aggregation_flush_loop_error")
