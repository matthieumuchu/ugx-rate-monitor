"""Fetch once from the given sources and print what came back. No Redis needed.

    python -m ratemonitor.check_sources reference binance_p2p

Use this first when switching from demo to live data: it shows straight away
whether a provider has changed its address or its response shape.
"""

from __future__ import annotations

import asyncio
import sys

import httpx

from ratemonitor.fetcher import build_sources


async def check(names: tuple[str, ...]) -> int:
    failures = 0
    async with httpx.AsyncClient(headers={"User-Agent": "ugx-rate-monitor/0.1"}) as client:
        for source in build_sources(names, client):
            try:
                for event in await source.fetch():
                    print(f"OK    {source.name:12} {event.pair:9} {event.side:4} {event.price}")
            except Exception as exc:  # noqa: BLE001 - report every kind of failure
                failures += 1
                print(f"FAIL  {source.name:12} {exc!r}")
    return failures


def main() -> None:
    names = tuple(sys.argv[1:]) or ("reference", "binance_p2p")
    sys.exit(1 if asyncio.run(check(names)) else 0)


if __name__ == "__main__":
    main()
