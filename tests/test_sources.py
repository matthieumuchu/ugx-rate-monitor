"""Sources are tested against a fake HTTP transport: no network is touched."""

import json
from decimal import Decimal

import httpx
import pytest

from ratemonitor.sources.base import SourceError
from ratemonitor.sources.binance_p2p import BinanceP2PSource
from ratemonitor.sources.demo import DemoSource
from ratemonitor.sources.reference import ReferenceRateSource


def client_returning(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


async def test_reference_source_reads_the_ugx_rate():
    def handler(request):
        return httpx.Response(200, json={"result": "success", "rates": {"UGX": 3712.5, "KES": 129}})

    async with client_returning(handler) as client:
        (event,) = await ReferenceRateSource(client).fetch()
    assert (event.source, event.pair, event.side) == ("reference", "USD/UGX", "mid")
    assert event.price == Decimal("3712.5")


async def test_reference_source_rejects_an_error_payload():
    def handler(request):
        return httpx.Response(200, json={"result": "error", "error-type": "unsupported-code"})

    async with client_returning(handler) as client:
        with pytest.raises(SourceError):
            await ReferenceRateSource(client).fetch()


async def test_reference_source_raises_on_http_error():
    async with client_returning(lambda request: httpx.Response(503)) as client:
        with pytest.raises(httpx.HTTPStatusError):
            await ReferenceRateSource(client).fetch()


def binance_handler(prices_by_side):
    def handler(request):
        body = json.loads(request.content)
        assert body["asset"] == "USDT" and body["fiat"] == "UGX"
        adverts = [{"adv": {"price": price}} for price in prices_by_side[body["tradeType"]]]
        return httpx.Response(200, json={"code": "000000", "data": adverts})

    return handler


async def test_binance_source_returns_median_buy_and_sell():
    handler = binance_handler(
        {"BUY": ["3780.00", "3790.00", "3800.00"], "SELL": ["3720.00", "3730.00"]}
    )
    async with client_returning(handler) as client:
        buy, sell = await BinanceP2PSource(client).fetch()
    assert (buy.side, buy.price) == ("buy", Decimal("3790.00"))
    assert (sell.side, sell.price) == ("sell", Decimal("3725.00"))
    assert buy.pair == sell.pair == "USDT/UGX"


async def test_binance_source_fails_when_one_side_has_no_adverts():
    handler = binance_handler({"BUY": ["3780.00"], "SELL": []})
    async with client_returning(handler) as client:
        with pytest.raises(SourceError, match="SELL"):
            await BinanceP2PSource(client).fetch()


async def test_binance_source_fails_on_an_unexpected_shape():
    def handler(request):
        return httpx.Response(200, json={"data": [{"unexpected": True}]})

    async with client_returning(handler) as client:
        with pytest.raises(SourceError, match="shape"):
            await BinanceP2PSource(client).fetch()


async def test_demo_source_is_repeatable_and_plausible():
    first = await DemoSource(seed=7).fetch()
    second = await DemoSource(seed=7).fetch()
    assert [e.price for e in first] == [e.price for e in second]
    reference, buy, sell = (e.price for e in first)
    assert sell <= buy and reference < buy
