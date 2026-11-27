from datetime import UTC, datetime
from decimal import Decimal

import pytest

from ratemonitor.events import RateEvent


def make(**overrides) -> RateEvent:
    values = dict(source="reference", pair="USD/UGX", side="mid", price=Decimal("3712.50"))
    values.update(overrides)
    return RateEvent.new(**values)


def test_round_trip_through_stream_fields_keeps_every_value():
    event = make(batch_id="b1", observed_at=datetime(2026, 11, 25, 12, 0, tzinfo=UTC))
    assert RateEvent.from_fields(event.to_fields()) == event


def test_price_survives_as_exact_decimal():
    event = make(price=Decimal("3712.123456"))
    assert RateEvent.from_fields(event.to_fields()).price == Decimal("3712.123456")


def test_each_event_gets_its_own_id():
    assert make().event_id != make().event_id


@pytest.mark.parametrize("price", ["0", "-5", "NaN", "Infinity"])
def test_rejects_prices_that_are_not_positive_numbers(price):
    with pytest.raises(ValueError):
        make(price=Decimal(price))


def test_rejects_unknown_side():
    with pytest.raises(ValueError):
        make(side="middle")


def test_rejects_naive_timestamp():
    with pytest.raises(ValueError):
        make(observed_at=datetime(2026, 11, 25, 12, 0))


@pytest.mark.parametrize("missing", ["event_id", "source", "pair", "side", "price", "observed_at"])
def test_from_fields_reports_a_missing_field(missing):
    fields = make().to_fields()
    del fields[missing]
    with pytest.raises(ValueError, match=missing):
        RateEvent.from_fields(fields)


def test_from_fields_rejects_a_price_that_is_not_a_number():
    fields = make().to_fields() | {"price": "abc"}
    with pytest.raises(ValueError, match="bad price"):
        RateEvent.from_fields(fields)
