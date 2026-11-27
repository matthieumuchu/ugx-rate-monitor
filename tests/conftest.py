from __future__ import annotations

import fakeredis.aioredis
import pytest
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import StaticPool

from ratemonitor.config import Settings
from ratemonitor.db import create_tables, make_session_factory
from ratemonitor.stream import ensure_group


@pytest.fixture
def settings() -> Settings:
    return Settings(stream_name="rates-test", consumer_group="db-writer-test")


@pytest.fixture
async def redis(settings):
    """An in-memory stand-in for Redis that understands streams."""
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    await ensure_group(client, settings.stream_name, settings.consumer_group)
    yield client
    await client.aclose()


@pytest.fixture
async def session_factory():
    """A fresh in-memory SQLite database per test."""
    engine = create_async_engine(
        "sqlite+aiosqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False}
    )
    await create_tables(engine)
    yield make_session_factory(engine)
    await engine.dispose()
