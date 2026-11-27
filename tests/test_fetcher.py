from decimal import Decimal

import httpx
import pytest

from ratemonitor.events import RateEvent
from ratemonitor.fetcher import build_sources, fetch_all, run_once


class FixedSource:
    def __init__(self, name, *events):
        self.name = name
        self._events = events

    async def fetch(self):
        return list(self._events)


class BrokenSource:
    name = "broken"

    async def fetch(self):
        raise RuntimeError("provider is down")


def event(side, price, source="binance_p2p"):
    return RateEvent.new(source=source, pair="USDT/UGX", side=side, price=Decimal(price))


async def test_one_failing_source_does_not_stop_the_others():
    events = await fetch_all([BrokenSource(), FixedSource("p2p", event("buy", "3780"))])
    assert [e.side for e in events] == ["buy"]


async def test_events_from_one_cycle_share_a_batch_id_and_reference_comes_first():
    sources = [
        FixedSource("p2p", event("buy", "3780"), event("sell", "3720")),
        FixedSource("ref", event("mid", "3700", source="reference")),
    ]
    events = await fetch_all(sources)
    assert [e.side for e in events] == ["mid", "buy", "sell"]
    assert len({e.batch_id for e in events}) == 1 and events[0].batch_id


async def test_two_cycles_get_different_batch_ids():
    source = FixedSource("p2p", event("buy", "3780"))
    first, second = await fetch_all([source]), await fetch_all([source])
    assert first[0].batch_id != second[0].batch_id


async def test_run_once_publishes_every_event_to_the_stream(redis, settings):
    source = FixedSource("p2p", event("buy", "3780"), event("sell", "3720"))
    assert await run_once([source], redis, settings.stream_name) == 2
    entries = await redis.xrange(settings.stream_name)
    assert [fields["side"] for _, fields in entries] == ["buy", "sell"]
    assert RateEvent.from_fields(entries[0][1]).price == Decimal("3780")


async def test_build_sources_rejects_an_unknown_name():
    async with httpx.AsyncClient() as client:
        assert [s.name for s in build_sources(("reference", "binance_p2p"), client)] == [
            "reference",
            "binance_p2p",
        ]
        with pytest.raises(ValueError, match="nope"):
            build_sources(("demo", "nope"), client)
