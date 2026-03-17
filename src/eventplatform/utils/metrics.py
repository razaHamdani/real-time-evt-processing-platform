"""Simple in-process metrics counters for observability.

These are exposed via the /analytics/status endpoint.
For production, replace with prometheus_client.
"""
from __future__ import annotations

import time
from collections import defaultdict
from threading import Lock


class Counter:
    def __init__(self) -> None:
        self._value = 0
        self._lock = Lock()

    def inc(self, n: int = 1) -> None:
        with self._lock:
            self._value += n

    @property
    def value(self) -> int:
        return self._value


class Gauge:
    def __init__(self) -> None:
        self._value: float = 0
        self._lock = Lock()

    def set(self, v: float) -> None:
        with self._lock:
            self._value = v

    @property
    def value(self) -> float:
        return self._value


# Global metrics
events_ingested = Counter()
events_processed = Counter()
events_written_to_pg = Counter()
events_sent_to_dlq = Counter()
batch_flush_duration_ms = Gauge()
backpressure_active = Gauge()
