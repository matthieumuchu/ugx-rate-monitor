"""Service 3 of 3: a read-only HTTP API over the data model.

The API never talks to Redis or to the rate providers. It only reads what the
consumer has already written, so it stays fast and keeps working if a
provider is down.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Query
from pydantic import BaseModel, ConfigDict, field_serializer
from sqlalchemy import and_, func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ratemonitor.config import load_settings
from ratemonitor.db import as_utc, create_tables, make_engine, make_session_factory
from ratemonitor.models import RateObservation, SpreadSnapshot


class _Out(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    @field_serializer("observed_at", check_fields=False)
    def _utc(self, value: datetime) -> str:
        return as_utc(value).isoformat()


class RateOut(_Out):
    source: str
    pair: str
    side: str
    price: Decimal  # sent as a JSON string, so no client rounds it as a float
    observed_at: datetime


class SpreadOut(_Out):
    observed_at: datetime
    reference: Decimal
    p2p_buy: Decimal
    p2p_sell: Decimal
    p2p_mid: Decimal
    premium_pct: Decimal
    p2p_spread_pct: Decimal


class AlertOut(_Out):
    triggered: bool
    premium_pct: Decimal
    threshold_pct: Decimal
    observed_at: datetime


def create_app(session_factory: async_sessionmaker[AsyncSession] | None = None) -> FastAPI:
    """Build the app. Tests pass their own session factory; production passes none."""
    state: dict[str, async_sessionmaker[AsyncSession]] = {}

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        if session_factory is not None:
            state["sessions"] = session_factory
            yield
            return
        engine = make_engine(load_settings().database_url)
        await create_tables(engine)
        state["sessions"] = make_session_factory(engine)
        yield
        await engine.dispose()

    app = FastAPI(title="UGX rate monitor", version="0.1.0", lifespan=lifespan)

    async def get_session() -> AsyncIterator[AsyncSession]:
        async with state["sessions"]() as session:
            yield session

    # (No "from __future__ import annotations" in this file: FastAPI must be
    # able to see this locally defined type when it inspects the endpoints.)
    Session = Annotated[AsyncSession, Depends(get_session)]

    async def latest_snapshot(session: AsyncSession) -> SpreadSnapshot:
        snapshot = await session.scalar(
            select(SpreadSnapshot).order_by(SpreadSnapshot.observed_at.desc()).limit(1)
        )
        if snapshot is None:
            raise HTTPException(status_code=404, detail="no spread snapshot yet")
        return snapshot

    @app.get("/health")
    async def health(session: Session) -> dict[str, str]:
        await session.execute(text("SELECT 1"))
        return {"status": "ok"}

    @app.get("/rates/latest", response_model=list[RateOut])
    async def rates_latest(session: Session):
        """The newest observation for each source and side."""
        newest = (
            select(
                RateObservation.source,
                RateObservation.side,
                func.max(RateObservation.observed_at).label("observed_at"),
            )
            .group_by(RateObservation.source, RateObservation.side)
            .subquery()
        )
        rows = await session.scalars(
            select(RateObservation)
            .join(
                newest,
                and_(
                    RateObservation.source == newest.c.source,
                    RateObservation.side == newest.c.side,
                    RateObservation.observed_at == newest.c.observed_at,
                ),
            )
            .order_by(RateObservation.source, RateObservation.side)
        )
        return rows.all()

    @app.get("/spread/latest", response_model=SpreadOut)
    async def spread_latest(session: Session):
        return await latest_snapshot(session)

    @app.get("/spread/history", response_model=list[SpreadOut])
    async def spread_history(
        session: Session,
        hours: Annotated[int, Query(ge=1, le=24 * 90)] = 24,
        limit: Annotated[int, Query(ge=1, le=5000)] = 500,
    ):
        """Snapshots from the last `hours`, oldest first, at most `limit` (the newest ones)."""
        cutoff = datetime.now(UTC) - timedelta(hours=hours)
        rows = await session.scalars(
            select(SpreadSnapshot)
            .where(SpreadSnapshot.observed_at >= cutoff)
            .order_by(SpreadSnapshot.observed_at.desc())
            .limit(limit)
        )
        return list(reversed(rows.all()))

    @app.get("/alerts/premium", response_model=AlertOut)
    async def premium_alert(
        session: Session,
        threshold_pct: Annotated[Decimal, Query(ge=0, le=100)] = Decimal("2.0"),
    ):
        """Is the P2P rate at least `threshold_pct` percent above the reference rate?"""
        snapshot = await latest_snapshot(session)
        return AlertOut(
            triggered=snapshot.premium_pct >= threshold_pct,
            premium_pct=snapshot.premium_pct,
            threshold_pct=threshold_pct,
            observed_at=snapshot.observed_at,
        )

    return app


app = create_app()
