"""The one message type that travels through the stream.

A RateEvent is a fact: "source X saw price P for pair Y at time T".
Events are immutable and carry their own id, so a consumer that receives the
same event twice can recognise it and do nothing the second time.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation

SIDES = frozenset({"mid", "buy", "sell"})


@dataclass(frozen=True)
class RateEvent:
    event_id: str
    batch_id: str  # one id per fetch cycle; groups the prices seen together
    source: str
    pair: str  # e.g. "USD/UGX" or "USDT/UGX"
    side: str  # mid | buy | sell
    price: Decimal  # UGX per one unit of the base currency
    observed_at: datetime  # always timezone-aware UTC

    @classmethod
    def new(
        cls,
        *,
        source: str,
        pair: str,
        side: str,
        price: Decimal,
        batch_id: str = "",
        observed_at: datetime | None = None,
    ) -> RateEvent:
        event = cls(
            event_id=uuid.uuid4().hex,
            batch_id=batch_id,
            source=source,
            pair=pair,
            side=side,
            price=price,
            observed_at=observed_at or datetime.now(UTC),
        )
        event.validate()
        return event

    def validate(self) -> None:
        if self.side not in SIDES:
            raise ValueError(f"unknown side {self.side!r}")
        if not self.price.is_finite() or self.price <= 0:
            raise ValueError(f"price must be a positive number, got {self.price}")
        if self.observed_at.tzinfo is None:
            raise ValueError("observed_at must be timezone-aware")

    def to_fields(self) -> dict[str, str]:
        """Flatten to the string-to-string map a Redis stream entry holds."""
        return {
            "event_id": self.event_id,
            "batch_id": self.batch_id,
            "source": self.source,
            "pair": self.pair,
            "side": self.side,
            # Prices travel as strings: a float would lose precision.
            "price": str(self.price),
            "observed_at": self.observed_at.isoformat(),
        }

    @classmethod
    def from_fields(cls, fields: dict[str, str]) -> RateEvent:
        """Rebuild an event from a stream entry. Raises ValueError if malformed."""
        try:
            event = cls(
                event_id=fields["event_id"],
                batch_id=fields.get("batch_id", ""),
                source=fields["source"],
                pair=fields["pair"],
                side=fields["side"],
                price=Decimal(fields["price"]),
                observed_at=datetime.fromisoformat(fields["observed_at"]),
            )
        except KeyError as exc:
            raise ValueError(f"missing field {exc.args[0]!r}") from exc
        except InvalidOperation as exc:
            raise ValueError(f"bad price {fields.get('price')!r}") from exc
        event.validate()
        return event
