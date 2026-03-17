# Real-Time Event Processing Platform

A lightweight Kafka-like event pipeline built with **Redis Streams**, **FastAPI**, and **PostgreSQL**. Designed for real-time analytics workloads targeting **1M events/minute** throughput.

## Architecture

```
Clients --> FastAPI Ingest API --> Redis Streams (8 partitions)
                                        |
                                  Worker Cluster (4 workers)
                                        |
                              +---------+---------+
                              |                   |
                        events_raw          Summary Tables
                     (daily partitions)    (1m, 1h, 1d)
                              |                   |
                              +------- Dashboard Query API
```

### How It Works

1. **Ingest API** accepts events via `POST /events` or `POST /events/batch`, partitions them by `hash(user_id) % 8`, and writes to Redis Streams via `XADD`
2. **Workers** consume from all 8 stream partitions via `XREADGROUP`, buffer events in memory, and flush to PostgreSQL in batches of 5,000 using the `COPY` protocol (~200K rows/sec)
3. **Aggregation** happens in-memory per worker -- windowed counters (1m, 1h) are flushed to pre-aggregated summary tables via `UPSERT`
4. **Dashboard API** queries summary tables for fast analytics, never scanning raw events for aggregates

### Reliability

- **At-least-once delivery**: Messages are only `XACK`'d after successful PostgreSQL write. Crashes cause automatic redelivery
- **Dedup**: `ON CONFLICT (event_id, timestamp) DO NOTHING` handles duplicate deliveries
- **Backpressure**: 3-layer system -- HTTP 429 at the API, `noeviction` policy in Redis, semaphore in workers
- **Dead Letter Queue**: Failed messages retry with exponential backoff (1s, 2s, 4s) via `XPENDING` + `XCLAIM`. After 3 retries, moved to DLQ
- **Graceful shutdown**: `SIGTERM` handler drains buffers, flushes to PostgreSQL, bulk-ACKs, then exits (30s grace period)

## Tech Stack

| Component | Technology |
|-----------|-----------|
| API | FastAPI + uvicorn + uvloop + orjson |
| Queue | Redis Streams (8 partitioned keys) |
| Database | PostgreSQL 16 (daily partitions, BRIN indexes) |
| DB Driver | asyncpg (binary COPY protocol) |
| Config | pydantic-settings (env-var driven, `EVT_` prefix) |
| Logging | structlog (JSON) |

## Quick Start

### Prerequisites

- Docker and Docker Compose
- Python 3.10+

### Run with Docker

```bash
cd docker
docker compose up -d
```

This starts:
- **Redis** on port 6379 (2GB, AOF persistence, noeviction)
- **PostgreSQL** on port 5432 (tuned for write throughput)
- **API** on port 8000 (4 uvicorn workers)
- **Workers** x4 (each runs consumer, flusher, aggregator, claimer, partition manager)

### Run Locally (Development)

```bash
# Install dependencies
pip install -e ".[api,worker,dev]"

# Copy env file
cp .env.example .env

# Start infrastructure
cd docker && docker compose up -d redis postgres && cd ..

# Start API
uvicorn eventplatform.api.app:create_app --factory --reload --port 8000

# Start a worker (in another terminal)
python -m eventplatform.workers.processor
```

## API Reference

### Ingest

```bash
# Single event
curl -X POST http://localhost:8000/events \
  -H "Content-Type: application/json" \
  -d '{
    "event_id": "abc123",
    "event_type": "page_view",
    "timestamp": "2026-03-17T10:30:00Z",
    "user_id": "user_42",
    "properties": {"page": "/home", "value": 9.99}
  }'

# Batch (up to 1000 events)
curl -X POST http://localhost:8000/events/batch \
  -H "Content-Type: application/json" \
  -d '{"events": [...]}'
```

**Response** (202 Accepted):
```json
{"accepted": 1, "stream_key": "events:3"}
```

Returns **429** when backpressure is active (stream length > 100K).

### Analytics Dashboard

```bash
# Event counts by time window
GET /analytics/events/count?window=1m&event_type=click&start=...&end=...

# Unique users
GET /analytics/events/unique-users?window=1h&start=...&end=...

# Top event types
GET /analytics/events/top?limit=10&start=...&end=...

# Raw events for a user
GET /analytics/events/raw?user_id=user_42&limit=100

# System status (stream lengths, consumer lag, DLQ size)
GET /analytics/status
```

Supported windows: `1m`, `5m`, `15m`, `1h`, `1d`

### Admin

```bash
# View dead letter queue
GET /admin/dlq?limit=50

# Replay DLQ messages back into the pipeline
POST /admin/dlq/replay?count=100
```

### Health

```bash
GET /health
# {"status": "healthy", "redis": true, "postgres": true}
```

## Configuration

All settings are configured via environment variables with `EVT_` prefix:

| Variable | Default | Description |
|----------|---------|-------------|
| `EVT_REDIS_URL` | `redis://localhost:6379` | Redis connection URL |
| `EVT_PG_DSN` | `postgresql://eventplatform:eventplatform@localhost:5432/events_db` | PostgreSQL connection string |
| `EVT_STREAM_PARTITIONS` | `8` | Number of Redis Stream partitions |
| `EVT_CONSUMER_GROUP` | `processors` | Consumer group name |
| `EVT_BP_HIGH_WATERMARK` | `100000` | Backpressure activation threshold |
| `EVT_BP_LOW_WATERMARK` | `50000` | Backpressure deactivation threshold |
| `EVT_WRITER_BATCH_SIZE` | `5000` | Rows per COPY batch |
| `EVT_WRITER_FLUSH_INTERVAL_S` | `3.0` | Max seconds before partial batch flush |
| `EVT_MAX_RETRIES` | `3` | Retries before DLQ |
| `EVT_PARTITION_LOOKAHEAD_DAYS` | `7` | Days of future partitions to pre-create |
| `EVT_PARTITION_RETENTION_DAYS` | `90` | Days before partition is dropped |

See `.env.example` for the full list.

## Project Structure

```
src/eventplatform/
    config.py                  # pydantic-settings configuration
    models.py                  # Pydantic models (Event, EventBatch, etc.)
    api/
        app.py                 # FastAPI app factory + lifespan
        dependencies.py        # Redis, PG pool singletons
        middleware.py          # Request timing middleware
        routes/
            ingest.py          # POST /events, /events/batch
            dashboard.py       # GET /analytics/* + admin DLQ endpoints
            health.py          # GET /health
    queue/
        producer.py            # XADD with partition selection
        consumer.py            # XREADGROUP consumer loop
        streams.py             # Consumer group setup
        backpressure.py        # Stream length monitor with hysteresis
        dlq.py                 # Dead Letter Queue operations
    workers/
        processor.py           # Main worker entrypoint (5 async tasks)
        writer.py              # Batched COPY writer (size + time triggers)
        aggregator.py          # Windowed in-memory counters -> summary tables
        claim.py               # XPENDING + XCLAIM stale message retry
        partition_manager.py   # Leader-elected partition create/drop
    storage/
        pg_client.py           # asyncpg pool wrapper with COPY + temp table
        queries.py             # Dashboard query builders (summary table routing)
    utils/
        logging.py             # structlog setup
        metrics.py             # Prometheus metrics

docker/
    docker-compose.yml
    Dockerfile.api
    Dockerfile.worker
    postgres/
        init.sql               # Schema: partitioned tables, summaries, indexes
        postgresql.conf        # Write-optimized PostgreSQL config

tests/
    load/locustfile.py         # 1M events/min load test
```

## PostgreSQL Schema

- **`events_raw`**: Daily-partitioned by timestamp. BRIN index on timestamp, B-tree on `(event_type, timestamp)`, unique on `(event_id, timestamp)` for dedup
- **`events_summary_1m`**: 1-minute pre-aggregated rollups (event_count, unique_users, properties_sum)
- **`events_summary_1h`**: 1-hour rollups
- **`events_summary_1d`**: 1-day rollups

Partitions are auto-created 7 days ahead and auto-dropped after 90 days by a leader-elected worker task.

## Load Testing

```bash
# Install dev dependencies
pip install -e ".[dev]"

# Run load test (200 users, 90% batch / 10% single)
locust -f tests/load/locustfile.py --host http://localhost:8000 \
    -u 200 -r 50 --run-time 10m
```

Target: sustained 1M events/min, p99 ingest < 50ms, zero data loss.

## Worker Internals

Each worker process runs 5 concurrent async tasks:

1. **Consumer loop** -- reads from all 8 Redis stream partitions via `XREADGROUP`
2. **Batch flush loop** -- time-triggered flush every 3s for partial batches
3. **Aggregation flush loop** -- writes closed time windows to summary tables every 15s
4. **Stale claimer** -- scans PEL every 30s, retries stuck messages with exponential backoff
5. **Partition manager** -- hourly, leader-elected (Redis `SET NX`), creates/drops daily partitions

## License

MIT
