"""Synthetic rates, so the whole pipeline runs with no internet.

The reference rate takes a small random step each cycle and the P2P prices sit
a little above it. The numbers are made up; only their shape is realistic.
"""

from __future__ import annotations

import random
from decimal import Decimal

from ratemonitor.events import RateEvent

TWO_PLACES = Decimal("0.01")


class DemoSource:
    name = "demo"

    def __init__(self, *, seed: int | None = None, start: float = 3700.0) -> None:
        self._rng = random.Random(seed)
        self._reference = start

    async def fetch(self) -> list[RateEvent]:
        self._reference *= 1 + self._rng.uniform(-0.001, 0.001)
        buy = self._reference * (1 + self._rng.uniform(0.010, 0.020))
        sell = self._reference * (1 + self._rng.uniform(0.000, 0.008))

        def money(value: float) -> Decimal:
            return Decimal(str(value)).quantize(TWO_PLACES)

        # The names match the live sources, so downstream code cannot tell.
        return [
            RateEvent.new(
                source="reference", pair="USD/UGX", side="mid", price=money(self._reference)
            ),
            RateEvent.new(source="binance_p2p", pair="USDT/UGX", side="buy", price=money(buy)),
            RateEvent.new(source="binance_p2p", pair="USDT/UGX", side="sell", price=money(sell)),
        ]
