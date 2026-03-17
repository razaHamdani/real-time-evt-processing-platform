from __future__ import annotations

import asyncio
import json
import time
from datetime import datetime, timezone
from typing import Any

from eventplatform.config import Settings
from eventplatform.storage.pg_client import PgClient
from eventplatform.utils.logging import get_logger

logger = get_logger(__name__)


class BatchWriter:
    """Buffers events and flushes to PostgreSQL via COPY + temp table dedup.

    Dual-trigger flush: batch size threshold OR time interval, whichever comes first.
    Tracks Redis message IDs alongside rows so they can be bulk-XACK'd after flush.
    """

    def __init__(self, pg: PgClient, settings: Settings) -> None:
        self._pg = pg
        self._settings = settings
        self._buffer: list[tuple] = []
        self._msg_ids: list[tuple[str, str]] = []  # (stream_key, msg_id) pairs
        self._lock = asyncio.Lock()
        self._last_flush = time.monotonic()

    async def add(self, row: tuple, stream_key: str, msg_id: str) -> list[tuple[str, str]] | None:
        """Add a row to the buffer. Returns list of (stream_key, msg_id) if a flush occurred."""
        async with self._lock:
            self._buffer.append(row)
            self._msg_ids.append((stream_key, msg_id))
            if len(self._buffer) >= self._settings.writer_batch_size:
                return await self._flush()
        return None

    async def flush_loop(self) -> None:
        """Background task: flushes partial batches on time interval."""
        while True:
            await asyncio.sleep(self._settings.writer_flush_interval_s)
            async with self._lock:
                if self._buffer:
                    elapsed = time.monotonic() - self._last_flush
                    if elapsed >= self._settings.writer_flush_interval_s:
                        await self._flush()

    async def force_flush(self) -> list[tuple[str, str]]:
        """Force flush remaining buffer (used during graceful shutdown)."""
        async with self._lock:
            if self._buffer:
                return await self._flush()
        return []

    async def _flush(self) -> list[tuple[str, str]]:
        """COPY to staging, INSERT into raw with dedup, return msg_ids for ACK."""
        batch = self._buffer
        msg_ids = self._msg_ids
        self._buffer = []
        self._msg_ids = []
        self._last_flush = time.monotonic()

        batch_size = len(batch)
        start = time.perf_counter()

        try:
            inserted = await self._pg.copy_and_flush(batch)
            elapsed_ms = (time.perf_counter() - start) * 1000
            logger.info(
                "batch_flushed",
                batch_size=batch_size,
                inserted=inserted,
                deduped=batch_size - inserted,
                elapsed_ms=round(elapsed_ms, 1),
            )
            return msg_ids
        except Exception:
            logger.exception("batch_flush_failed", batch_size=batch_size)
            # Put rows back into buffer for retry
            self._buffer = batch + self._buffer
            self._msg_ids = msg_ids + self._msg_ids
            raise

    @property
    def buffer_size(self) -> int:
        return len(self._buffer)


def event_to_row(fields: dict[str, Any]) -> tuple:
    """Convert a Redis Stream message's fields dict into a PostgreSQL row tuple."""
    data = json.loads(fields["data"])
    ts = datetime.fromisoformat(data["timestamp"])
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return (
        data["event_id"],
        data["event_type"],
        ts,
        data["user_id"],
        data.get("session_id"),
        json.dumps(data.get("properties", {})),
        json.dumps(data.get("metadata", {})),
        datetime.now(timezone.utc),
    )
