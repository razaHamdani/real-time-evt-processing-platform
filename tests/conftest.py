import pytest


@pytest.fixture
def settings():
    from eventplatform.config import Settings

    return Settings(
        redis_url="redis://localhost:6379",
        pg_dsn="postgresql://eventplatform:eventplatform@localhost:5432/events_db",
    )
