"""Runs the pipeline against a real Redis and a real Postgres.

Skipped unless both are reachable. Start them with
    docker compose up -d redis postgres
then run
    pytest -m integration
CI runs this on every push using service containers.
"""

import os
import uuid
from decimal import Decimal

import httpx
import pytest
from redis.asyncio import Redis
from sqlalchemy import func, select

from ratemonitor.api import create_app
from ratemonitor.config import Settings
from ratemonitor.consumer import drain
from ratemonitor.db import create_tables, make_engine, make_session_factory
from ratemonitor.fetcher import run_once
from ratemonitor.models import RateObservation, SpreadSnapshot
from ratemonitor.sources.demo import DemoSource
from ratemonitor.stream import ensure_group

pytestmark = pytest.mark.integration

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql+asyncpg://rates:rates@localhost:5432/rates")


@pytest.fixture
async def real(request):
    redis = Redis.from_url(REDIS_URL, decode_responses=True)
    engine = make_engine(DATABASE_URL)
    try:
        await redis.ping()
        await create_tables(engine)
    except Exception as exc:  # noqa: BLE001 - any connection failure means "not available"
        await redis.aclose()
        await engine.dispose()
        pytest.skip(f"real Redis/Postgres not reachable: {exc!r}")
    # A unique stream per test run, so runs never see each other's events.
    settings = Settings(stream_name=f"rates-it-{uuid.uuid4().hex[:8]}", consumer_group="it")
    await ensure_group(redis, settings.stream_name, settings.consumer_group)
    yield redis, make_session_factory(engine), settings
    await redis.delete(settings.stream_name)
    await redis.aclose()
    await engine.dispose()


async def test_pipeline_on_real_redis_and_postgres(real):
    redis, session_factory, settings = real
    source = DemoSource(seed=3)
    for _ in range(4):
        await run_once([source], redis, settings.stream_name)

    async with session_factory() as session:
        before = await session.scalar(select(func.count()).select_from(SpreadSnapshot))

    # Hand the entries to a consumer that "crashes" before acknowledging...
    await redis.xreadgroup(settings.consumer_group, "c1", {settings.stream_name: ">"}, count=5)
    # ...then recover them, and read the rest as new.
    recovered = await drain(redis, session_factory, settings, "c1", pending=True)
    fresh = await drain(redis, session_factory, settings, "c1", pending=False, block_ms=50)
    assert (recovered, fresh) == (5, 7)

    # Replaying the whole stream again must not add rows (Postgres ON CONFLICT).
    await ensure_group(redis, settings.stream_name, "replay")
    replay = Settings(stream_name=settings.stream_name, consumer_group="replay")
    assert await drain(redis, session_factory, replay, "c2", pending=False, block_ms=50) == 12

    async with session_factory() as session:
        after = await session.scalar(select(func.count()).select_from(SpreadSnapshot))
        price = await session.scalar(
            select(RateObservation.price).order_by(RateObservation.id.desc()).limit(1)
        )
    assert after - before == 4
    assert isinstance(price, Decimal)  # NUMERIC comes back as an exact Decimal

    app = create_app(session_factory)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            latest = (await client.get("/spread/latest")).json()
            assert float(latest["premium_pct"]) > 0
            assert len((await client.get("/rates/latest")).json()) == 3
