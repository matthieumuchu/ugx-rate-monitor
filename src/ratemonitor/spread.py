"""The arithmetic, kept free of I/O so it is trivial to test."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

FOUR_PLACES = Decimal("0.0001")


@dataclass(frozen=True)
class Spread:
    reference: Decimal
    p2p_buy: Decimal
    p2p_sell: Decimal
    p2p_mid: Decimal
    premium_pct: Decimal  # how far the P2P mid sits above the reference rate
    p2p_spread_pct: Decimal  # gap between P2P buy and sell, as a share of the mid


def compute_spread(reference: Decimal, p2p_buy: Decimal, p2p_sell: Decimal) -> Spread:
    if reference <= 0 or p2p_buy <= 0 or p2p_sell <= 0:
        raise ValueError("all prices must be positive")
    p2p_mid = (p2p_buy + p2p_sell) / 2
    premium_pct = (p2p_mid - reference) / reference * 100
    p2p_spread_pct = (p2p_buy - p2p_sell) / p2p_mid * 100
    return Spread(
        reference=reference,
        p2p_buy=p2p_buy,
        p2p_sell=p2p_sell,
        p2p_mid=p2p_mid.quantize(FOUR_PLACES),
        premium_pct=premium_pct.quantize(FOUR_PLACES),
        p2p_spread_pct=p2p_spread_pct.quantize(FOUR_PLACES),
    )
