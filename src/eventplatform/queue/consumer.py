from __future__ import annotations

import asyncio
from typing import Any, Callable, Awaitable

import redis.asyncio as aioredis

from eventplatform.config import Settings
from eventplatform.utils.logging import get_logger

logger = get_logger(__name__)

ProcessFn = Callable[[str, str, dict[str, Any]], Awaitable[None]]
"""Signature: async def process(stream_key, msg_id, fields) -> None"""


class StreamConsumer:
    """Reads from all partition streams via XREADGROUP and dispatches to a processor."""

    def __init__(
        self,
        redis: aioredis.Redis,
        settings: Settings,
        consumer_name: str,
        process_fn: ProcessFn,
        auto_ack: bool = False,
    ) -> None:
        self._redis = redis
        self._settings = settings
        self._consumer_name = consumer_name
        self._process_fn = process_fn
        self._auto_ack = auto_ack
        self._running = True

    async def run(self) -> None:
        streams = {key: ">" for key in self._settings.all_stream_keys()}
        logger.info(
            "consumer_started",
            consumer=self._consumer_name,
            group=self._settings.consumer_group,
            streams=list(streams.keys()),
        )

        while self._running:
            try:
                results = await self._redis.xreadgroup(
                    groupname=self._settings.consumer_group,
                    consumername=self._consumer_name,
                    streams=streams,
                    count=self._settings.consumer_batch_size,
                    block=self._settings.consumer_block_ms,
                )
            except aioredis.ConnectionError:
                logger.error("redis_connection_lost", consumer=self._consumer_name)
                await asyncio.sleep(1)
                continue

            if not results:
                continue

            for stream_key, messages in results:
                for msg_id, fields in messages:
                    try:
                        await self._process_fn(stream_key, msg_id, fields)
                        if self._auto_ack:
                            await self._redis.xack(stream_key, self._settings.consumer_group, msg_id)
                    except Exception:
                        # Leave message in PEL for the claimer to retry
                        logger.exception(
                            "processing_failed",
                            stream=stream_key,
                            msg_id=msg_id,
                            consumer=self._consumer_name,
                        )

    def stop(self) -> None:
        self._running = False
