"""All configuration comes from environment variables, read once at start-up.

Keeping it in one frozen dataclass means the rest of the code never touches
os.environ, and tests can build a Settings object directly.
"""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    redis_url: str = "redis://localhost:6379/0"
    database_url: str = "postgresql+asyncpg://rates:rates@localhost:5432/rates"
    stream_name: str = "rates"
    consumer_group: str = "db-writer"
    fetch_interval_seconds: float = 30.0
    # How old a reference rate may be and still be used in a spread snapshot.
    # The reference rate moves about once a day, so the default is 24 hours.
    freshness_seconds: int = 86_400
    sources: tuple[str, ...] = ("demo",)


def load_settings() -> Settings:
    defaults = Settings()
    sources = os.getenv("SOURCES")
    return Settings(
        redis_url=os.getenv("REDIS_URL", defaults.redis_url),
        database_url=os.getenv("DATABASE_URL", defaults.database_url),
        stream_name=os.getenv("STREAM_NAME", defaults.stream_name),
        consumer_group=os.getenv("CONSUMER_GROUP", defaults.consumer_group),
        fetch_interval_seconds=float(
            os.getenv("FETCH_INTERVAL_SECONDS", defaults.fetch_interval_seconds)
        ),
        freshness_seconds=int(os.getenv("FRESHNESS_SECONDS", defaults.freshness_seconds)),
        sources=tuple(s.strip() for s in sources.split(",") if s.strip())
        if sources
        else defaults.sources,
    )
