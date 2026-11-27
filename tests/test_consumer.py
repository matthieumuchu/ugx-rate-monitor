import dataclasses
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from sqlalchemy import func, select

from ratemonitor.consumer import drain, handle_message
from ratemonitor.events import RateEvent
from ratemonitor.models import RateObservation, SpreadSnapshot
from ratemonitor.stream import publish

NOW = datetime(2026, 11, 25, 12, 0, tzinfo=UTC)
DAY = 86_400


def cycle(reference="3700", buy="3780", sell="3720", *, at=NOW, with_reference=True):
    """The events one fetch cycle produces, in publish order."""
    batch_id = uuid.uuid4().hex
    rows = [("binance_p2p", "USDT/UGX", "buy", buy), ("binance_p2p", "USDT/UGX", "sell", sell)]
    if with_reference:
        rows.insert(0, ("reference", "USD/UGX", "mid", reference))
    return [
        RateEvent.new(
            source=source,
            pair=pair,
            side=side,
            price=Decimal(price),
            batch_id=batch_id,
            observed_at=at,
        )
        for source, pair, side, price in rows
    ]


async def feed(session_factory, events, freshness=DAY):
    for event in events:
        await handle_message(session_factory, event.to_fields(), freshness)


async def count(session_factory, model) -> int:
    async with session_factory() as session:
        return await session.scalar(select(func.count()).select_from(model))


async def snapshots(session_factory):
    async with session_factory() as session:
        result = await session.scalars(select(SpreadSnapshot).order_by(SpreadSnapshot.id))
        return result.all()


async def test_a_full_cycle_stores_three_observations_and_one_snapshot(session_factory):
    await feed(session_factory, cycle())
    assert await count(session_factory, RateObservation) == 3
    (snapshot,) = await snapshots(session_factory)
    assert snapshot.reference == Decimal("3700")
    assert snapshot.p2p_mid == Decimal("3750")
    assert snapshot.premium_pct == Decimal("1.3514")
    assert snapshot.p2p_spread_pct == Decimal("1.6000")


async def test_delivering_every_event_twice_changes_nothing(session_factory):
    events = cycle()
    await feed(session_factory, events)
    await feed(session_factory, events)
    assert await count(session_factory, RateObservation) == 3
    assert await count(session_factory, SpreadSnapshot) == 1


async def test_no_snapshot_until_both_p2p_sides_have_arrived(session_factory):
    reference, buy, sell = cycle()
    await feed(session_factory, [reference, buy])
    assert await count(session_factory, SpreadSnapshot) == 0
    await feed(session_factory, [sell])
    assert await count(session_factory, SpreadSnapshot) == 1


async def test_events_arriving_out_of_order_still_give_one_snapshot(session_factory):
    reference, buy, sell = cycle()
    await feed(session_factory, [sell, buy, reference])
    (snapshot,) = await snapshots(session_factory)
    assert snapshot.reference == Decimal("3700")


async def test_a_recent_reference_is_reused_when_its_source_misses_a_cycle(session_factory):
    await feed(session_factory, cycle(reference="3700"))
    later = NOW + timedelta(minutes=5)
    await feed(session_factory, cycle(buy="3790", sell="3730", at=later, with_reference=False))
    first, second = await snapshots(session_factory)
    assert second.reference == Decimal("3700")
    assert second.p2p_mid == Decimal("3760")


async def test_a_stale_reference_is_not_used(session_factory):
    await feed(session_factory, cycle())
    much_later = NOW + timedelta(days=2)
    await feed(session_factory, cycle(at=much_later, with_reference=False))
    assert await count(session_factory, RateObservation) == 5
    assert await count(session_factory, SpreadSnapshot) == 1


async def test_no_snapshot_without_any_reference(session_factory):
    await feed(session_factory, cycle(with_reference=False))
    assert await count(session_factory, SpreadSnapshot) == 0


async def test_each_cycle_gets_its_own_snapshot(session_factory):
    await feed(session_factory, cycle())
    await feed(session_factory, cycle(reference="3705", at=NOW + timedelta(minutes=1)))
    assert await count(session_factory, SpreadSnapshot) == 2


async def test_a_malformed_message_is_skipped_not_raised(session_factory):
    await handle_message(session_factory, {"event_id": "x", "price": "abc"}, DAY)
    assert await count(session_factory, RateObservation) == 0


async def test_drain_stores_and_acknowledges_stream_entries(redis, session_factory, settings):
    for event in cycle():
        await publish(redis, settings.stream_name, event)
    await redis.xadd(settings.stream_name, {"garbage": "1"})

    processed = await drain(redis, session_factory, settings, "c1", pending=False, block_ms=10)

    assert processed == 4
    assert await count(session_factory, RateObservation) == 3
    assert await count(session_factory, SpreadSnapshot) == 1
    pending = await redis.xpending(settings.stream_name, settings.consumer_group)
    assert pending["pending"] == 0
    # Nothing new left to read.
    assert await drain(redis, session_factory, settings, "c1", pending=False, block_ms=10) == 0


async def test_unacknowledged_entries_are_redelivered_after_a_crash(
    redis, session_factory, settings
):
    events = cycle()
    for event in events:
        await publish(redis, settings.stream_name, event)
    # Simulate a consumer that was handed the entries, wrote the first one to
    # the database, then died before acknowledging anything.
    await redis.xreadgroup(settings.consumer_group, "c1", {settings.stream_name: ">"})
    await handle_message(session_factory, events[0].to_fields(), DAY)

    recovered = await drain(redis, session_factory, settings, "c1", pending=True)

    assert recovered == 3
    assert await count(session_factory, RateObservation) == 3  # first one not doubled
    assert await count(session_factory, SpreadSnapshot) == 1
    pending = await redis.xpending(settings.stream_name, settings.consumer_group)
    assert pending["pending"] == 0


async def test_event_without_batch_id_is_stored_but_makes_no_snapshot(session_factory):
    events = [dataclasses.replace(event, batch_id="") for event in cycle()]
    await feed(session_factory, events)
    assert await count(session_factory, RateObservation) == 3
    assert await count(session_factory, SpreadSnapshot) == 0
