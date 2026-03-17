from __future__ import annotations

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_prefix="EVT_")

    # --- API ---
    api_host: str = "0.0.0.0"
    api_port: int = 8000
    api_workers: int = 4

    # --- Redis ---
    redis_url: str = "redis://localhost:6379"

    # --- PostgreSQL ---
    pg_dsn: str = "postgresql://eventplatform:eventplatform@localhost:5432/events_db"
    pg_pool_min: int = 5
    pg_pool_max: int = 20

    # --- Redis Streams ---
    stream_prefix: str = "events"
    stream_partitions: int = 8
    consumer_group: str = "processors"
    consumer_batch_size: int = 100
    consumer_block_ms: int = 2000

    # --- Backpressure ---
    bp_high_watermark: int = 100_000
    bp_low_watermark: int = 50_000
    bp_check_interval_s: float = 1.0

    # --- Retry / DLQ ---
    max_retries: int = 3
    retry_base_delay_s: float = 1.0
    dlq_stream: str = "events:dlq"

    # --- Writer ---
    writer_batch_size: int = 5_000
    writer_flush_interval_s: float = 3.0

    # --- Aggregation ---
    aggregation_windows: list[int] = Field(default=[60, 3600])

    # --- Partition Management ---
    partition_lookahead_days: int = 7
    partition_retention_days: int = 90

    def stream_key(self, partition: int) -> str:
        return f"{self.stream_prefix}:{partition}"

    def all_stream_keys(self) -> list[str]:
        return [self.stream_key(i) for i in range(self.stream_partitions)]


@lru_cache
def get_settings() -> Settings:
    return Settings()
