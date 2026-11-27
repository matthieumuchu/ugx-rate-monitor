"""Service 1 of 3: ask every source for prices and publish them as events.

The fetcher knows nothing about the database. Its only job is to turn
"what the providers say right now" into events on the stream.
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import uuid

import httpx
from redis.asyncio import Redis

from ratemonitor.config import Settings, load_settings
from ratemonitor.events import RateEvent
from ratemonitor.sources.base import RateSource
from ratemonitor.sources.binance_p2p import BinanceP2PSource
from ratemonitor.sources.demo import DemoSource
from ratemonitor.sources.reference import ReferenceRateSource
from ratemonitor.stream import publish

log = logging.getLogger("ratemonitor.fetcher")


def build_sources(names: tuple[str, ...], client: httpx.AsyncClient) -> list[RateSource]:
    factories = {
        "reference": lambda: ReferenceRateSource(client),
        "binance_p2p": lambda: BinanceP2PSource(client),
        "demo": lambda: DemoSource(),
    }
    unknown = [name for name in names if name not in factories]
    if unknown:
        raise ValueError(f"unknown source(s): {', '.join(unknown)}")
    return [factories[name]() for name in names]


async def fetch_all(sources: list[RateSource]) -> list[RateEvent]:
    """Call every source at the same time; one failing source does not stop the rest."""
    results = await asyncio.gather(*(s.fetch() for s in sources), return_exceptions=True)
    batch_id = uuid.uuid4().hex
    events: list[RateEvent] = []
    for source, result in zip(sources, results, strict=True):
        if isinstance(result, BaseException):
            log.warning("source %s failed: %r", source.name, result)
            continue
        events.extend(dataclasses.replace(event, batch_id=batch_id) for event in result)
    # Reference first, so by the time the P2P prices arrive the consumer
    # already has the reference rate from the same cycle.
    events.sort(key=lambda event: event.side != "mid")
    return events


async def run_once(sources: list[RateSource], redis: Redis, stream: str) -> int:
    events = await fetch_all(sources)
    for event in events:
        await publish(redis, stream, event)
    return len(events)


async def run_forever(settings: Settings) -> None:
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    async with httpx.AsyncClient(headers={"User-Agent": "ugx-rate-monitor/0.1"}) as client:
        sources = build_sources(settings.sources, client)
        log.info("fetching from %s every %ss", settings.sources, settings.fetch_interval_seconds)
        try:
            while True:
                published = await run_once(sources, redis, settings.stream_name)
                log.info("published %d event(s)", published)
                await asyncio.sleep(settings.fetch_interval_seconds)
        finally:
            await redis.aclose()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    asyncio.run(run_forever(load_settings()))


if __name__ == "__main__":
    main()
