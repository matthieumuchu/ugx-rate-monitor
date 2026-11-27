from datetime import UTC, datetime, timedelta
from decimal import Decimal

import httpx
import pytest

from ratemonitor.api import create_app
from ratemonitor.consumer import drain
from ratemonitor.fetcher import run_once
from ratemonitor.sources.demo import DemoSource
from tests.test_consumer import cycle, feed


@pytest.fixture
async def client(session_factory):
    app = create_app(session_factory)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
            yield http


def now():
    return datetime.now(UTC)


async def test_health(client):
    response = await client.get("/health")
    assert response.status_code == 200 and response.json() == {"status": "ok"}


async def test_spread_endpoints_return_404_before_any_data(client):
    assert (await client.get("/spread/latest")).status_code == 404
    assert (await client.get("/alerts/premium")).status_code == 404
    assert (await client.get("/rates/latest")).json() == []
    assert (await client.get("/spread/history")).json() == []


async def test_latest_spread_is_the_newest_snapshot(client, session_factory):
    await feed(session_factory, cycle(reference="3700", at=now() - timedelta(minutes=10)))
    await feed(session_factory, cycle(reference="3710", at=now()))
    body = (await client.get("/spread/latest")).json()
    assert Decimal(body["reference"]) == Decimal("3710")
    assert isinstance(body["premium_pct"], str)  # money and percentages travel as strings
    assert body["observed_at"].endswith("+00:00")


async def test_latest_rates_gives_one_row_per_source_and_side(client, session_factory):
    await feed(session_factory, cycle(buy="3780", at=now() - timedelta(minutes=10)))
    await feed(session_factory, cycle(buy="3795", at=now()))
    rows = (await client.get("/rates/latest")).json()
    assert [(r["source"], r["side"]) for r in rows] == [
        ("binance_p2p", "buy"),
        ("binance_p2p", "sell"),
        ("reference", "mid"),
    ]
    assert Decimal(rows[0]["price"]) == Decimal("3795")


async def test_history_is_oldest_first_and_respects_the_window_and_limit(client, session_factory):
    await feed(session_factory, cycle(reference="3600", at=now() - timedelta(hours=30)))
    for minutes, reference in ((30, "3700"), (20, "3705"), (10, "3710")):
        at = now() - timedelta(minutes=minutes)
        await feed(session_factory, cycle(reference=reference, at=at))

    day = (await client.get("/spread/history", params={"hours": 24})).json()
    assert [Decimal(row["reference"]) for row in day] == [3700, 3705, 3710]

    newest_two = (await client.get("/spread/history", params={"limit": 2})).json()
    assert [Decimal(row["reference"]) for row in newest_two] == [3705, 3710]

    two_days = (await client.get("/spread/history", params={"hours": 48})).json()
    assert len(two_days) == 4


async def test_history_rejects_out_of_range_parameters(client):
    assert (await client.get("/spread/history", params={"hours": 0})).status_code == 422
    assert (await client.get("/spread/history", params={"limit": 999999})).status_code == 422


async def test_premium_alert_triggers_at_or_above_the_threshold(client, session_factory):
    await feed(session_factory, cycle(at=now()))  # premium is 1.3514%
    below = (await client.get("/alerts/premium", params={"threshold_pct": "1.0"})).json()
    exact = (await client.get("/alerts/premium", params={"threshold_pct": "1.3514"})).json()
    above = (await client.get("/alerts/premium", params={"threshold_pct": "1.5"})).json()
    assert (below["triggered"], exact["triggered"], above["triggered"]) == (True, True, False)
    default = (await client.get("/alerts/premium")).json()
    assert Decimal(default["threshold_pct"]) == Decimal("2.0") and default["triggered"] is False


async def test_whole_pipeline_from_source_to_api(client, redis, session_factory, settings):
    """Fetcher -> stream -> consumer -> database -> API, with nothing mocked in between."""
    source = DemoSource(seed=1)
    for _ in range(3):
        assert await run_once([source], redis, settings.stream_name) == 3
    assert await drain(redis, session_factory, settings, "c1", pending=False, block_ms=10) == 9

    history = (await client.get("/spread/history")).json()
    assert len(history) == 3
    latest = (await client.get("/spread/latest")).json()
    assert latest == history[-1]
    assert 0 < Decimal(latest["premium_pct"]) < 3
    assert len((await client.get("/rates/latest")).json()) == 3
