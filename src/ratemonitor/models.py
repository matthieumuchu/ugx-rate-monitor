"""The data model the consumer builds from events.

rate_observations  one row per event: the raw history, never updated
spread_snapshots   one row per fetch cycle: the derived numbers the API serves
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal

from sqlalchemy import DateTime, Index, Numeric, String
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

PRICE = Numeric(18, 6)
PERCENT = Numeric(9, 4)


class Base(DeclarativeBase):
    pass


class RateObservation(Base):
    __tablename__ = "rate_observations"

    id: Mapped[int] = mapped_column(primary_key=True)
    # UNIQUE is what makes the consumer idempotent: the database itself
    # refuses a second copy of the same event.
    event_id: Mapped[str] = mapped_column(String(32), unique=True)
    batch_id: Mapped[str] = mapped_column(String(32), index=True)
    source: Mapped[str] = mapped_column(String(32))
    pair: Mapped[str] = mapped_column(String(16))
    side: Mapped[str] = mapped_column(String(4))
    price: Mapped[Decimal] = mapped_column(PRICE)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))

    __table_args__ = (
        # Serves "latest price for this source and side".
        Index("ix_rate_latest", "source", "side", "observed_at"),
    )


class SpreadSnapshot(Base):
    __tablename__ = "spread_snapshots"

    id: Mapped[int] = mapped_column(primary_key=True)
    batch_id: Mapped[str] = mapped_column(String(32), unique=True)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    reference: Mapped[Decimal] = mapped_column(PRICE)
    p2p_buy: Mapped[Decimal] = mapped_column(PRICE)
    p2p_sell: Mapped[Decimal] = mapped_column(PRICE)
    p2p_mid: Mapped[Decimal] = mapped_column(PRICE)
    premium_pct: Mapped[Decimal] = mapped_column(PERCENT)
    p2p_spread_pct: Mapped[Decimal] = mapped_column(PERCENT)
