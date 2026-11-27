"""Service 2 of 3: read events from the stream and build the data model.

Delivery is "at least once": if this process dies after writing to Postgres
but before acknowledging, Redis hands the same event over again on restart.
That is safe because writing an event twice changes nothing (see store_event).
"""

from __future__ import annotations

import asyncio
import logging
import socket
from datetime import timedelta

from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ratemonitor.config import Settings, load_settings
from ratemonitor.db import create_tables, make_engine, make_session_factory
from ratemonitor.events import RateEvent
from ratemonitor.models import RateObservation, SpreadSnapshot
from ratemonitor.spread import compute_spread
from ratemonitor.stream import ack, ensure_group, read_batch

log = logging.getLogger("ratemonitor.consumer")


def _insert(session: AsyncSession, model):
    """INSERT that supports ON CONFLICT on both Postgres and SQLite (tests)."""
    dialect = session.get_bind().dialect.name
    return (postgresql.insert if dialect == "postgresql" else sqlite.insert)(model)


async def store_event(session: AsyncSession, event: RateEvent) -> bool:
    """Insert the observation. Returns False if this event was already stored."""
    statement = (
        _insert(session, RateObservation)
        .values(
            event_id=event.event_id,
            batch_id=event.batch_id,
            source=event.source,
            pair=event.pair,
            side=event.side,
            price=event.price,
            observed_at=event.observed_at,
        )
        .on_conflict_do_nothing(index_elements=["event_id"])
    )
    result = await session.execute(statement)
    return result.rowcount == 1


async def maybe_snapshot(session: AsyncSession, event: RateEvent, freshness_seconds: int) -> bool:
    """Write a spread snapshot once a fetch cycle has a buy, a sell and a reference.

    Buy and sell must come from the same cycle as the event. The reference
    rate may come from an earlier cycle if it is still fresh, because it
    changes rarely and its provider may be down for a cycle.
    """
    if not event.batch_id:
        return False
    rows = (
        await session.scalars(
            select(RateObservation).where(RateObservation.batch_id == event.batch_id)
        )
    ).all()
    by_side = {row.side: row.price for row in rows}
    buy, sell, reference = by_side.get("buy"), by_side.get("sell"), by_side.get("mid")
    if buy is None or sell is None:
        return False
    if reference is None:
        cutoff = event.observed_at - timedelta(seconds=freshness_seconds)
        reference = await session.scalar(
            select(RateObservation.price)
            .where(RateObservation.side == "mid", RateObservation.observed_at >= cutoff)
            .order_by(RateObservation.observed_at.desc())
            .limit(1)
        )
        if reference is None:
            return False

    spread = compute_spread(reference, buy, sell)
    statement = (
        _insert(session, SpreadSnapshot)
        .values(
            batch_id=event.batch_id,
            observed_at=event.observed_at,
            reference=spread.reference,
            p2p_buy=spread.p2p_buy,
            p2p_sell=spread.p2p_sell,
            p2p_mid=spread.p2p_mid,
            premium_pct=spread.premium_pct,
            p2p_spread_pct=spread.p2p_spread_pct,
        )
        .on_conflict_do_nothing(index_elements=["batch_id"])
    )
    result = await session.execute(statement)
    return result.rowcount == 1


async def handle_message(
    session_factory: async_sessionmaker[AsyncSession],
    fields: dict[str, str],
    freshness_seconds: int,
) -> None:
    try:
        event = RateEvent.from_fields(fields)
    except ValueError as exc:
        # A malformed entry will never become valid. Log it and move on,
        # otherwise it would block the stream forever.
        log.error("skipping malformed event %r: %s", fields, exc)
        return
    # One transaction: the observation and its snapshot land together or not at all.
    async with session_factory() as session, session.begin():
        if await store_event(session, event):
            await maybe_snapshot(session, event, freshness_seconds)


async def drain(
    redis: Redis,
    session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
    consumer_name: str,
    *,
    pending: bool,
    block_ms: int = 5000,
) -> int:
    """Read one batch, process it, acknowledge each entry. Returns how many."""
    entries = await read_batch(
        redis,
        settings.stream_name,
        settings.consumer_group,
        consumer_name,
        pending=pending,
        block_ms=block_ms,
    )
    for entry_id, fields in entries:
        await handle_message(session_factory, fields, settings.freshness_seconds)
        # Acknowledge only after the database commit succeeded.
        await ack(redis, settings.stream_name, settings.consumer_group, entry_id)
    return len(entries)


async def run_forever(settings: Settings) -> None:
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    engine = make_engine(settings.database_url)
    await create_tables(engine)
    session_factory = make_session_factory(engine)
    await ensure_group(redis, settings.stream_name, settings.consumer_group)
    consumer_name = socket.gethostname()
    try:
        # First finish anything left unacknowledged by a previous run.
        while await drain(redis, session_factory, settings, consumer_name, pending=True):
            pass
        log.info("consumer %s waiting for events", consumer_name)
        while True:
            processed = await drain(redis, session_factory, settings, consumer_name, pending=False)
            if processed:
                log.info("processed %d event(s)", processed)
    finally:
        await redis.aclose()
        await engine.dispose()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    asyncio.run(run_forever(load_settings()))


if __name__ == "__main__":
    main()
