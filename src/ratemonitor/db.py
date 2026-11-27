from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from ratemonitor.models import Base


def make_engine(database_url: str) -> AsyncEngine:
    return create_async_engine(database_url, pool_pre_ping=True)


def make_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)


async def create_tables(engine: AsyncEngine) -> None:
    # Fine for a small project. With a team, schema changes would go through
    # a migration tool such as Alembic instead.
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)


def as_utc(value: datetime) -> datetime:
    """SQLite (used in tests) drops the timezone; everything stored is UTC."""
    return value if value.tzinfo else value.replace(tzinfo=UTC)
