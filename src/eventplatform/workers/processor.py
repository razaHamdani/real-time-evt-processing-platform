from __future__ import annotations

import asyncio
import json
import os
import signal
import socket
from typing import Any

import redis.asyncio as aioredis

from eventplatform.config import Settings, get_settings
from eventplatform.queue.consumer import StreamConsumer
from eventplatform.queue.streams import ensure_consumer_groups
from eventplatform.storage.pg_client import PgClient
from eventplatform.utils.logging import get_logger, setup_logging
from eventplatform.workers.aggregator import WindowedAggregator
from eventplatform.workers.claim import StaleClaimer
from eventplatform.workers.partition_manager import partition_manager_loop
from eventplatform.workers.writer import BatchWriter, event_to_row

logger = get_logger(__name__)


def make_consumer_name() -> str:
    hostname = socket.gethostname()
    pid = os.getpid()
    return f"worker-{hostname}-{pid}"


class EventProcessor:
    """Orchestrates: deserialize -> aggregate -> write to batch -> bulk ACK after flush."""

    def __init__(
        self,
        writer: BatchWriter,
        aggregator: WindowedAggregator,
        redis: aioredis.Redis,
        settings: Settings,
    ) -> None:
        self._writer = writer
        self._aggregator = aggregator
        self._redis = redis
        self._settings = settings

    async def process(self, stream_key: str, msg_id: str, fields: dict[str, Any]) -> None:
        row = event_to_row(fields)

        # Feed event data to the windowed aggregator
        event_data = json.loads(fields["data"])
        self._aggregator.record(event_data)

        flushed_ids = await self._writer.add(row, stream_key, msg_id)
        if flushed_ids:
            await self._bulk_ack(flushed_ids)

    async def _bulk_ack(self, msg_ids: list[tuple[str, str]]) -> None:
        """ACK all messages that were part of a flushed batch."""
        pipe = self._redis.pipeline(transaction=False)
        for stream_key, msg_id in msg_ids:
            pipe.xack(stream_key, self._settings.consumer_group, msg_id)
        await pipe.execute()
        logger.info("bulk_ack", count=len(msg_ids))


async def run_worker() -> None:
    setup_logging()
    settings = get_settings()
    consumer_name = make_consumer_name()
    logger.info("worker_starting", consumer=consumer_name)

    redis = aioredis.from_url(settings.redis_url, decode_responses=True)
    pg = await PgClient.create(settings)

    await ensure_consumer_groups(redis, settings)

    writer = BatchWriter(pg, settings)
    aggregator = WindowedAggregator(pg, settings)
    processor = EventProcessor(writer, aggregator, redis, settings)

    consumer = StreamConsumer(
        redis=redis,
        settings=settings,
        consumer_name=consumer_name,
        process_fn=processor.process,
    )

    # Graceful shutdown
    shutdown_event = asyncio.Event()

    def _handle_signal(sig: int) -> None:
        logger.info("shutdown_signal", signal=sig, consumer=consumer_name)
        consumer.stop()
        shutdown_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _handle_signal, sig)
        except NotImplementedError:
            # Windows doesn't support add_signal_handler
            signal.signal(sig, lambda s, f: _handle_signal(s))

    # Start background tasks
    claimer = StaleClaimer(redis, settings, consumer_name, process_fn=processor.process)
    flush_task = asyncio.create_task(writer.flush_loop())
    agg_task = asyncio.create_task(aggregator.flush_loop())
    partition_task = asyncio.create_task(
        partition_manager_loop(pg, redis, settings, consumer_name)
    )
    claimer_task = asyncio.create_task(claimer.run())
    consumer_task = asyncio.create_task(consumer.run())

    # Wait for shutdown signal
    await shutdown_event.wait()

    # Drain: flush remaining buffer, aggregation windows, and ACK
    logger.info("draining", consumer=consumer_name, buffer_size=writer.buffer_size)
    flush_task.cancel()
    agg_task.cancel()
    partition_task.cancel()
    claimer_task.cancel()

    # Flush writer first (raw events to PG)
    flushed_ids = await writer.force_flush()
    if flushed_ids:
        await processor._bulk_ack(flushed_ids)

    # Flush any closed aggregation windows
    await aggregator.flush_closed_windows()

    consumer_task.cancel()
    await redis.aclose()
    await pg.close()
    logger.info("worker_stopped", consumer=consumer_name)


def main() -> None:
    asyncio.run(run_worker())


if __name__ == "__main__":
    main()
