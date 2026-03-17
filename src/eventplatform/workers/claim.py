from __future__ import annotations

import asyncio
from typing import Any

import redis.asyncio as aioredis

from eventplatform.config import Settings
from eventplatform.queue.dlq import send_to_dlq
from eventplatform.utils.logging import get_logger

logger = get_logger(__name__)

CLAIM_INTERVAL_S = 30  # Check for stale messages every 30 seconds
PENDING_SCAN_COUNT = 100


class StaleClaimer:
    """Periodically scans PEL for stale messages, re-processes or sends to DLQ.

    Uses XPENDING + XCLAIM with exponential backoff based on delivery count.
    """

    def __init__(
        self,
        redis: aioredis.Redis,
        settings: Settings,
        consumer_name: str,
        process_fn: Any = None,
    ) -> None:
        self._redis = redis
        self._settings = settings
        self._consumer_name = consumer_name
        self._process_fn = process_fn

    async def run(self) -> None:
        """Background loop: scans PEL and claims stale messages."""
        logger.info("claimer_started", consumer=self._consumer_name)
        while True:
            try:
                await self._scan_all_streams()
            except Exception:
                logger.exception("claimer_error")
            await asyncio.sleep(CLAIM_INTERVAL_S)

    async def _scan_all_streams(self) -> None:
        for stream_key in self._settings.all_stream_keys():
            await self._scan_stream(stream_key)

    async def _scan_stream(self, stream_key: str) -> None:
        try:
            pending = await self._redis.xpending_range(
                stream_key,
                self._settings.consumer_group,
                min="-",
                max="+",
                count=PENDING_SCAN_COUNT,
            )
        except Exception:
            return

        for entry in pending:
            msg_id = entry["message_id"]
            delivery_count = entry["times_delivered"]
            idle_ms = entry["time_since_delivered"]

            # Exponential backoff: base_delay * 2^(delivery_count - 1)
            min_idle_ms = int(
                self._settings.retry_base_delay_s * (2 ** (delivery_count - 1)) * 1000
            )

            if idle_ms < min_idle_ms:
                continue  # Not idle long enough for this retry level

            if delivery_count > self._settings.max_retries:
                # Exceeded max retries -> DLQ
                await self._move_to_dlq(stream_key, msg_id, delivery_count)
            else:
                # Claim and leave in PEL for the consumer to re-process
                await self._claim_message(stream_key, msg_id, min_idle_ms)

    async def _claim_message(self, stream_key: str, msg_id: str, min_idle_ms: int) -> None:
        try:
            claimed = await self._redis.xclaim(
                stream_key,
                self._settings.consumer_group,
                self._consumer_name,
                min_idle_time=min_idle_ms,
                message_ids=[msg_id],
            )
            if claimed and self._process_fn:
                _, fields = claimed[0]
                logger.info("message_claimed_for_retry", stream=stream_key, msg_id=msg_id)
                try:
                    await self._process_fn(stream_key, msg_id, fields)
                    await self._redis.xack(
                        stream_key, self._settings.consumer_group, msg_id
                    )
                except Exception:
                    logger.exception(
                        "retry_processing_failed", stream=stream_key, msg_id=msg_id
                    )
            elif claimed:
                logger.warning(
                    "message_claimed_no_processor", stream=stream_key, msg_id=msg_id
                )
        except Exception:
            logger.exception("claim_failed", stream=stream_key, msg_id=msg_id)

    async def _move_to_dlq(self, stream_key: str, msg_id: str, delivery_count: int) -> None:
        try:
            # Claim the message to get its data
            claimed = await self._redis.xclaim(
                stream_key,
                self._settings.consumer_group,
                self._consumer_name,
                min_idle_time=0,
                message_ids=[msg_id],
            )
            if claimed:
                _, fields = claimed[0]
                await send_to_dlq(
                    self._redis,
                    self._settings,
                    stream_key,
                    msg_id,
                    fields,
                    error=f"Exceeded max retries ({self._settings.max_retries})",
                    delivery_count=delivery_count,
                )
                # ACK the original message now that it's in DLQ
                await self._redis.xack(
                    stream_key, self._settings.consumer_group, msg_id
                )
        except Exception:
            logger.exception("dlq_move_failed", stream=stream_key, msg_id=msg_id)
