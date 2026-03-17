from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import ORJSONResponse

from eventplatform.api.dependencies import (
    close_pg,
    close_redis,
    get_redis,
    init_pg,
    init_redis,
    set_backpressure_monitor,
)
from eventplatform.api.middleware import TimingMiddleware
from eventplatform.api.routes import dashboard, health, ingest
from eventplatform.config import get_settings
from eventplatform.queue.backpressure import BackpressureMonitor
from eventplatform.utils.logging import setup_logging

_bp_task: asyncio.Task | None = None


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    global _bp_task
    setup_logging()
    settings = get_settings()
    await init_redis(settings)
    await init_pg(settings)

    # Start backpressure monitor
    redis = get_redis()
    bp_monitor = BackpressureMonitor(redis, settings)
    set_backpressure_monitor(bp_monitor)
    _bp_task = asyncio.create_task(bp_monitor.check_loop())

    yield

    if _bp_task:
        _bp_task.cancel()
    await close_redis()
    await close_pg()


def create_app() -> FastAPI:
    app = FastAPI(
        title="Event Processing Platform",
        version="0.1.0",
        default_response_class=ORJSONResponse,
        lifespan=lifespan,
    )
    app.add_middleware(TimingMiddleware)
    app.include_router(health.router)
    app.include_router(ingest.router)
    app.include_router(dashboard.router)
    app.include_router(dashboard.admin_router)
    return app
