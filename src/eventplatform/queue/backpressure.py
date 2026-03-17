from __future__ import annotations

import asyncio

import redis.asyncio as aioredis

from eventplatform.config import Settings
from eventplatform.models import BackpressureStatus
from eventplatform.utils.logging import get_logger

logger = get_logger(__name__)


class BackpressureMonitor:
    """Polls Redis Stream lengths and sets a throttle flag using dual-watermark hysteresis.

    - High watermark: average stream length exceeds threshold -> activate throttle
    - Low watermark: average stream length drops below threshold -> deactivate throttle
    """

    def __init__(self, redis: aioredis.Redis, settings: Settings) -> None:
        self._redis = redis
        self._settings = settings
        self._throttled = False
        self._stream_lengths: dict[str, int] = {}

    async def check_loop(self) -> None:
        """Background task: polls stream lengths periodically."""
        while True:
            try:
                total_length = 0
                for stream_key in self._settings.all_stream_keys():
                    length = await self._redis.xlen(stream_key)
                    self._stream_lengths[stream_key] = length
                    total_length += length

                avg_length = total_length / max(self._settings.stream_partitions, 1)

                was_throttled = self._throttled
                if avg_length > self._settings.bp_high_watermark:
                    self._throttled = True
                elif avg_length < self._settings.bp_low_watermark:
                    self._throttled = False

                if self._throttled != was_throttled:
                    logger.warning(
                        "backpressure_changed",
                        throttled=self._throttled,
                        avg_length=int(avg_length),
                        total_length=total_length,
                    )
            except Exception:
                logger.exception("backpressure_check_error")

            await asyncio.sleep(self._settings.bp_check_interval_s)

    def is_throttled(self) -> bool:
        return self._throttled

    def get_status(self) -> BackpressureStatus:
        return BackpressureStatus(
            throttled=self._throttled,
            stream_lengths=self._stream_lengths,
            high_watermark=self._settings.bp_high_watermark,
            low_watermark=self._settings.bp_low_watermark,
        )
