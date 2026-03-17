from __future__ import annotations

import hashlib
import time

import redis.asyncio as aioredis

from eventplatform.config import Settings
from eventplatform.models import Event
from eventplatform.utils.logging import get_logger

logger = get_logger(__name__)


def partition_for(user_id: str, num_partitions: int) -> int:
    digest = hashlib.md5(user_id.encode(), usedforsecurity=False).hexdigest()
    return int(digest, 16) % num_partitions


class Producer:
    def __init__(self, redis: aioredis.Redis, settings: Settings) -> None:
        self._redis = redis
        self._settings = settings

    async def send(self, event: Event) -> tuple[str, str]:
        """Publish a single event to the appropriate partition stream.

        Returns (stream_key, message_id).
        """
        partition = partition_for(event.user_id, self._settings.stream_partitions)
        stream_key = self._settings.stream_key(partition)
        msg_id = await self._redis.xadd(
            stream_key,
            {
                "data": event.model_dump_json(),
                "produced_at": str(time.time()),
            },
        )
        return stream_key, msg_id

    async def send_batch(self, events: list[Event]) -> dict[str, int]:
        """Publish a batch of events. Returns {stream_key: count}."""
        counts: dict[str, int] = {}
        pipe = self._redis.pipeline(transaction=False)

        for event in events:
            partition = partition_for(event.user_id, self._settings.stream_partitions)
            stream_key = self._settings.stream_key(partition)
            pipe.xadd(
                stream_key,
                {
                    "data": event.model_dump_json(),
                    "produced_at": str(time.time()),
                },
            )
            counts[stream_key] = counts.get(stream_key, 0) + 1

        await pipe.execute()
        return counts
