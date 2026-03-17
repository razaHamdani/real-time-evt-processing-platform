from __future__ import annotations

from datetime import datetime
from enum import Enum
from uuid import uuid4

from pydantic import BaseModel, Field


class EventType(str, Enum):
    PAGE_VIEW = "page_view"
    CLICK = "click"
    PURCHASE = "purchase"
    CUSTOM = "custom"


class Event(BaseModel):
    event_id: str = Field(default_factory=lambda: uuid4().hex)
    event_type: EventType
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    user_id: str
    session_id: str | None = None
    properties: dict = Field(default_factory=dict)
    metadata: dict = Field(default_factory=dict)


class EventBatch(BaseModel):
    events: list[Event]


class IngestResponse(BaseModel):
    accepted: int
    stream_key: str


class BatchIngestResponse(BaseModel):
    accepted: int
    partitions: dict[str, int]


class BackpressureStatus(BaseModel):
    throttled: bool
    stream_lengths: dict[str, int]
    high_watermark: int
    low_watermark: int


class HealthResponse(BaseModel):
    status: str
    redis: bool
    postgres: bool
