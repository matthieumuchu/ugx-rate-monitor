from decimal import Decimal

import pytest

from ratemonitor.sources.base import SourceError
from ratemonitor.sources.binance_p2p import median_price
from ratemonitor.spread import compute_spread


def test_premium_and_spread_for_round_numbers():
    spread = compute_spread(Decimal("3700"), Decimal("3780"), Decimal("3720"))
    assert spread.p2p_mid == Decimal("3750.0000")
    # (3750 - 3700) / 3700 * 100
    assert spread.premium_pct == Decimal("1.3514")
    # (3780 - 3720) / 3750 * 100
    assert spread.p2p_spread_pct == Decimal("1.6000")


def test_premium_is_negative_when_p2p_is_below_reference():
    assert compute_spread(Decimal("3800"), Decimal("3760"), Decimal("3740")).premium_pct < 0


@pytest.mark.parametrize("bad", [(0, 1, 1), (1, 0, 1), (1, 1, -1)])
def test_rejects_non_positive_prices(bad):
    with pytest.raises(ValueError):
        compute_spread(*(Decimal(value) for value in bad))


def test_median_of_odd_and_even_counts():
    assert median_price([Decimal(3), Decimal(1), Decimal(2)]) == Decimal(2)
    assert median_price([Decimal(4), Decimal(1), Decimal(3), Decimal(2)]) == Decimal("2.5")


def test_median_ignores_one_extreme_advert():
    prices = [Decimal(3750), Decimal(3752), Decimal(3755), Decimal(3758), Decimal(9999)]
    assert median_price(prices) == Decimal(3755)


def test_median_of_nothing_is_an_error():
    with pytest.raises(SourceError):
        median_price([])
