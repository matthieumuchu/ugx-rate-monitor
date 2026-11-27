"""Mid-market USD/UGX reference rate from a free public API (no key needed).

This is a mid-market rate, close to but not the same as the Bank of Uganda
official rate. Swap the URL and the parsing to change provider.
"""

from __future__ import annotations

from decimal import Decimal

import httpx

from ratemonitor.events import RateEvent
from ratemonitor.sources.base import SourceError


class ReferenceRateSource:
    name = "reference"
    URL = "https://open.er-api.com/v6/latest/USD"

    def __init__(self, client: httpx.AsyncClient) -> None:
        # The HTTP client is passed in, so tests can hand over a fake one.
        self._client = client

    async def fetch(self) -> list[RateEvent]:
        response = await self._client.get(self.URL, timeout=10)
        response.raise_for_status()
        data = response.json()
        if data.get("result") != "success" or "UGX" not in data.get("rates", {}):
            raise SourceError("reference API returned no UGX rate")
        # str() first: Decimal(3712.5) would copy the float's rounding error.
        price = Decimal(str(data["rates"]["UGX"]))
        return [RateEvent.new(source=self.name, pair="USD/UGX", side="mid", price=price)]
