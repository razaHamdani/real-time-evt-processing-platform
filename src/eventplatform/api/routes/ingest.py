from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import JSONResponse

from eventplatform.api.dependencies import get_backpressure_monitor, get_redis
from eventplatform.config import Settings, get_settings
from eventplatform.models import BatchIngestResponse, Event, EventBatch, IngestResponse
from eventplatform.queue.backpressure import BackpressureMonitor
from eventplatform.queue.producer import Producer

router = APIRouter(tags=["ingest"])


def _get_producer(
    redis=Depends(get_redis),
    settings: Settings = Depends(get_settings),
) -> Producer:
    return Producer(redis, settings)


def _check_backpressure() -> None:
    bp = get_backpressure_monitor()
    if bp.is_throttled():
        raise HTTPException(
            status_code=429,
            detail="Backpressure active: consumers are behind. Retry later.",
            headers={"Retry-After": "5"},
        )


@router.post("/events", response_model=IngestResponse, status_code=202)
async def ingest_event(
    event: Event,
    producer: Producer = Depends(_get_producer),
    _: None = Depends(_check_backpressure),
):
    stream_key, _ = await producer.send(event)
    return IngestResponse(accepted=1, stream_key=stream_key)


@router.post("/events/batch", response_model=BatchIngestResponse, status_code=202)
async def ingest_batch(
    batch: EventBatch,
    producer: Producer = Depends(_get_producer),
    _: None = Depends(_check_backpressure),
):
    if not batch.events:
        raise HTTPException(status_code=400, detail="Empty batch")

    counts = await producer.send_batch(batch.events)
    total = sum(counts.values())
    return BatchIngestResponse(accepted=total, partitions=counts)


@router.get("/backpressure")
async def backpressure_status():
    bp = get_backpressure_monitor()
    return bp.get_status()
