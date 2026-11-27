from __future__ import annotations

from typing import Protocol

from ratemonitor.events import RateEvent


class SourceError(Exception):
    """A provider answered, but not with something we can use."""


class RateSource(Protocol):
    """Anything with a name and an async fetch() is a source.

    The fetcher only depends on this shape, so adding a provider means adding
    one class; nothing else changes.
    """

    name: str

    async def fetch(self) -> list[RateEvent]: ...
