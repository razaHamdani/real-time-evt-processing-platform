from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import redis.asyncio as aioredis

from eventplatform.config import Settings
from eventplatform.utils.logging import get_logger

logger = get_logger(__name__)


async def send_to_dlq(
    redis: aioredis.Redis,
    settings: Settings,
    stream_key: str,
    msg_id: str,
    fields: dict[str, Any],
    error: str,
    delivery_count: int,
) -> str:
    """Move a failed message to the dead letter queue stream."""
    dlq_msg_id = await redis.xadd(
        settings.dlq_stream,
        {
            "data": fields.get("data", ""),
            "produced_at": fields.get("produced_at", ""),
            "source_stream": stream_key,
            "original_id": msg_id,
            "error": error[:1000],  # Truncate long error messages
            "delivery_count": str(delivery_count),
            "failed_at": datetime.now(timezone.utc).isoformat(),
        },
    )
    logger.warning(
        "sent_to_dlq",
        source_stream=stream_key,
        original_id=msg_id,
        dlq_id=dlq_msg_id,
        delivery_count=delivery_count,
    )
    return dlq_msg_id


async def read_dlq(
    redis: aioredis.Redis,
    settings: Settings,
    count: int = 50,
) -> list[tuple[str, dict[str, Any]]]:
    """Read the most recent DLQ entries."""
    results = await redis.xrevrange(settings.dlq_stream, count=count)
    return results


async def replay_dlq(
    redis: aioredis.Redis,
    settings: Settings,
    count: int = 100,
) -> int:
    """Re-inject DLQ messages back into their source streams."""
    entries = await redis.xrange(settings.dlq_stream, count=count)
    replayed = 0

    pipe = redis.pipeline(transaction=False)
    dlq_ids_to_delete = []

    for msg_id, fields in entries:
        source_stream = fields.get("source_stream", "")
        if not source_stream:
            continue
        pipe.xadd(
            source_stream,
            {
                "data": fields.get("data", ""),
                "produced_at": fields.get("produced_at", ""),
            },
        )
        dlq_ids_to_delete.append(msg_id)
        replayed += 1

    if dlq_ids_to_delete:
        await pipe.execute()
        # Remove replayed entries from DLQ
        await redis.xdel(settings.dlq_stream, *dlq_ids_to_delete)

    logger.info("dlq_replayed", count=replayed)
    return replayed
