"""Load test: target 1M events/minute against the ingest API.

Usage:
    locust -f tests/load/locustfile.py --host http://localhost:8000

For 1M events/min with batch size 100:
    locust -f tests/load/locustfile.py --host http://localhost:8000 \
        -u 200 -r 50 --run-time 10m
"""
from __future__ import annotations

import random
import string
import time
from uuid import uuid4

from locust import HttpUser, between, task


def random_user_id() -> str:
    return f"user_{random.randint(1, 100_000)}"


def random_session_id() -> str:
    return f"sess_{uuid4().hex[:12]}"


EVENT_TYPES = ["page_view", "click", "purchase", "custom"]


def make_event() -> dict:
    return {
        "event_id": uuid4().hex,
        "event_type": random.choice(EVENT_TYPES),
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime()),
        "user_id": random_user_id(),
        "session_id": random_session_id(),
        "properties": {
            "page": f"/page/{random.randint(1, 1000)}",
            "value": round(random.uniform(0, 100), 2),
        },
        "metadata": {
            "source": "load_test",
            "version": "1.0",
        },
    }


class EventIngestUser(HttpUser):
    wait_time = between(0.01, 0.05)

    @task(1)
    def ingest_single(self):
        self.client.post("/events", json=make_event())

    @task(9)
    def ingest_batch(self):
        batch = {"events": [make_event() for _ in range(100)]}
        self.client.post("/events/batch", json=batch)
