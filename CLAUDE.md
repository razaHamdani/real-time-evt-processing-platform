# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project

Real-time event processing platform: FastAPI ingest API -> Redis Streams -> async worker cluster -> PostgreSQL. Target: 1M events/min.

## Build & Run

```bash
# Install (editable, all extras)
pip install -e ".[api,worker,dev]"

# Start infrastructure
docker compose -f docker/docker-compose.yml up -d redis postgres

# Run API server (local dev)
uvicorn eventplatform.api.app:create_app --factory --reload --port 8000

# Run worker process
python -m eventplatform.workers.processor

# Full stack via Docker
docker compose -f docker/docker-compose.yml up --build
```

## Test Commands

```bash
pytest                              # All tests
pytest tests/test_api/              # API tests only
pytest -k "test_producer"           # Single test by name
ruff check src/                     # Lint
```

Load test: `locust -f tests/load/locustfile.py --host http://localhost:8000`

## Architecture

```
Client -> FastAPI (ingest.py) -> Redis Streams (8 partitions) -> Worker Cluster -> PostgreSQL
                                                                      |
                                  Dashboard API (dashboard.py) <------+
```

### Key modules
- `src/eventplatform/api/` - FastAPI app, ingest + dashboard routes, backpressure middleware
- `src/eventplatform/queue/` - Redis Streams producer, consumer, backpressure monitor, DLQ
- `src/eventplatform/workers/` - Processor (main loop), BatchWriter (COPY to PG), WindowedAggregator, StaleClaimer, PartitionManager
- `src/eventplatform/storage/` - asyncpg client, dashboard query builders

### Critical data flow
1. Ingest endpoint checks backpressure (429 if throttled), then XADD to partition `hash(user_id) % 8`
2. Consumer reads via XREADGROUP, feeds to BatchWriter buffer
3. BatchWriter flushes to PG via COPY (staging table) + INSERT ON CONFLICT for dedup
4. XACK happens in bulk AFTER successful PG flush (not per-message)
5. Aggregator maintains in-memory windowed counters, UPSERTs to summary tables on window close
6. StaleClaimer scans PEL for stuck messages, retries with exponential backoff, sends to DLQ after 3 failures

### PostgreSQL schema
- `events_raw` - Daily partitioned (RANGE on timestamp), BRIN index, ON CONFLICT dedup by event_id
- `events_summary_1m/1h/1d` - Pre-aggregated summary tables (UPSERT by workers)
- `events_staging` - UNLOGGED staging table for COPY + dedup pattern

### Configuration
All settings via `EVT_` prefixed env vars. See `src/eventplatform/config.py` and `.env.example`.
