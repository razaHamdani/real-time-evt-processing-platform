-- ============================================================
-- Raw Events: Daily-partitioned table
-- ============================================================
CREATE TABLE IF NOT EXISTS events_raw (
    event_id       TEXT        NOT NULL,
    event_type     TEXT        NOT NULL,
    timestamp      TIMESTAMPTZ NOT NULL,
    user_id        TEXT        NOT NULL,
    session_id     TEXT,
    properties     JSONB       NOT NULL DEFAULT '{}',
    metadata       JSONB       NOT NULL DEFAULT '{}',
    inserted_at    TIMESTAMPTZ NOT NULL DEFAULT now()
) PARTITION BY RANGE (timestamp);

-- BRIN index: tiny footprint, ideal for time-ordered append-only data
CREATE INDEX IF NOT EXISTS idx_events_raw_ts_brin
    ON events_raw USING BRIN (timestamp) WITH (pages_per_range = 32);

-- B-tree for filtered queries (event_type + time range)
CREATE INDEX IF NOT EXISTS idx_events_raw_type_ts
    ON events_raw (event_type, timestamp);

-- Unique index enables ON CONFLICT dedup; must include partition key
CREATE UNIQUE INDEX IF NOT EXISTS idx_events_raw_event_id
    ON events_raw (event_id, timestamp);

-- ============================================================
-- Pre-Aggregated Summary Tables
-- ============================================================

-- 1-minute rollups
CREATE TABLE IF NOT EXISTS events_summary_1m (
    window_start   TIMESTAMPTZ      NOT NULL,
    event_type     TEXT             NOT NULL,
    event_count    BIGINT           NOT NULL DEFAULT 0,
    unique_users   BIGINT           NOT NULL DEFAULT 0,
    properties_sum DOUBLE PRECISION NOT NULL DEFAULT 0,
    PRIMARY KEY (window_start, event_type)
);

-- 1-hour rollups
CREATE TABLE IF NOT EXISTS events_summary_1h (
    window_start   TIMESTAMPTZ      NOT NULL,
    event_type     TEXT             NOT NULL,
    event_count    BIGINT           NOT NULL DEFAULT 0,
    unique_users   BIGINT           NOT NULL DEFAULT 0,
    properties_sum DOUBLE PRECISION NOT NULL DEFAULT 0,
    PRIMARY KEY (window_start, event_type)
);

-- 1-day rollups
CREATE TABLE IF NOT EXISTS events_summary_1d (
    window_start   DATE             NOT NULL,
    event_type     TEXT             NOT NULL,
    event_count    BIGINT           NOT NULL DEFAULT 0,
    unique_users   BIGINT           NOT NULL DEFAULT 0,
    properties_sum DOUBLE PRECISION NOT NULL DEFAULT 0,
    PRIMARY KEY (window_start, event_type)
);

-- ============================================================
-- Create initial partitions: today + next 7 days
-- ============================================================
DO $$
DECLARE
    d DATE;
    part_name TEXT;
BEGIN
    FOR i IN 0..7 LOOP
        d := CURRENT_DATE + i;
        part_name := 'events_raw_' || to_char(d, 'YYYYMMDD');
        IF NOT EXISTS (
            SELECT 1 FROM pg_class WHERE relname = part_name
        ) THEN
            EXECUTE format(
                'CREATE TABLE %I PARTITION OF events_raw FOR VALUES FROM (%L) TO (%L)',
                part_name, d, d + 1
            );
        END IF;
    END LOOP;
END $$;
