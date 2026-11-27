"""USDT/UGX prices from Binance P2P adverts.

"buy" is what a person pays to buy 1 USDT; "sell" is what they receive for
selling 1 USDT. Each is the median of the top adverts, so one odd advert
cannot move the number.

The endpoint is the one the Binance P2P web page itself calls. It is not a
documented public API and can change without notice.
"""

from __future__ import annotations

import asyncio
from decimal import Decimal, InvalidOperation

import httpx

from ratemonitor.events import RateEvent
from ratemonitor.sources.base import SourceError


def median_price(prices: list[Decimal]) -> Decimal:
    if not prices:
        raise SourceError("no prices to take a median of")
    ordered = sorted(prices)
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[middle]
    return (ordered[middle - 1] + ordered[middle]) / 2


class BinanceP2PSource:
    name = "binance_p2p"
    URL = "https://p2p.binance.com/bapi/c2c/v2/friendly/c2c/adv/search"

    def __init__(self, client: httpx.AsyncClient, *, fiat: str = "UGX", rows: int = 10) -> None:
        self._client = client
        self._fiat = fiat
        self._rows = rows

    async def _side_price(self, trade_type: str) -> Decimal:
        payload = {
            "asset": "USDT",
            "fiat": self._fiat,
            "tradeType": trade_type,  # BUY or SELL, from the customer's side
            "page": 1,
            "rows": self._rows,
            "payTypes": [],
        }
        response = await self._client.post(self.URL, json=payload, timeout=10)
        response.raise_for_status()
        adverts = response.json().get("data") or []
        try:
            prices = [Decimal(advert["adv"]["price"]) for advert in adverts]
        except (KeyError, TypeError, InvalidOperation) as exc:
            raise SourceError("unexpected Binance P2P response shape") from exc
        if not prices:
            raise SourceError(f"no {trade_type} adverts for USDT/{self._fiat}")
        return median_price(prices)

    async def fetch(self) -> list[RateEvent]:
        # Both sides are requested at the same time, not one after the other.
        buy, sell = await asyncio.gather(self._side_price("BUY"), self._side_price("SELL"))
        pair = f"USDT/{self._fiat}"
        return [
            RateEvent.new(source=self.name, pair=pair, side="buy", price=buy),
            RateEvent.new(source=self.name, pair=pair, side="sell", price=sell),
        ]
