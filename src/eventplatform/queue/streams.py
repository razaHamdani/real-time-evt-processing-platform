from __future__ import annotations

import redis.asyncio as aioredis

from eventplatform.config import Settings
from eventplatform.utils.logging import get_logger

logger = get_logger(__name__)


async def ensure_consumer_groups(redis: aioredis.Redis, settings: Settings) -> None:
    """Create consumer groups on all partition streams (idempotent)."""
    for stream_key in settings.all_stream_keys():
        try:
            await redis.xgroup_create(
                name=stream_key,
                groupname=settings.consumer_group,
                id="0",
                mkstream=True,
            )
            logger.info("consumer_group_created", stream=stream_key, group=settings.consumer_group)
        except aioredis.ResponseError as exc:
            if "BUSYGROUP" in str(exc):
                pass  # group already exists
            else:
                raise
