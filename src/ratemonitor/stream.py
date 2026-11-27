"""Thin wrapper over the four Redis Streams commands the project uses.

XADD        append an event to the stream
XGROUP      create a consumer group (a shared reading position)
XREADGROUP  hand this consumer entries nobody in the group has been given
XACK        tell Redis an entry is fully processed
"""

from __future__ import annotations

from redis.asyncio import Redis
from redis.exceptions import ResponseError

from ratemonitor.events import RateEvent

MAX_STREAM_LENGTH = 10_000


async def publish(redis: Redis, stream: str, event: RateEvent) -> str:
    # The cap keeps Redis memory bounded; Postgres is the long-term store.
    return await redis.xadd(stream, event.to_fields(), maxlen=MAX_STREAM_LENGTH, approximate=True)


async def ensure_group(redis: Redis, stream: str, group: str) -> None:
    try:
        # id="0": a new group starts from the beginning of the stream.
        await redis.xgroup_create(stream, group, id="0", mkstream=True)
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):  # BUSYGROUP = the group already exists
            raise


async def read_batch(
    redis: Redis,
    stream: str,
    group: str,
    consumer: str,
    *,
    pending: bool,
    count: int = 50,
    block_ms: int = 5000,
) -> list[tuple[str, dict[str, str]]]:
    """Return [(entry_id, fields), ...].

    pending=True re-reads entries this consumer was given earlier but never
    acknowledged (it crashed mid-way). pending=False waits for new entries.
    """
    response = await redis.xreadgroup(
        group,
        consumer,
        {stream: "0" if pending else ">"},
        count=count,
        block=None if pending else block_ms,
    )
    if not response:
        return []
    _, entries = response[0]
    return list(entries)


async def ack(redis: Redis, stream: str, group: str, entry_id: str) -> None:
    await redis.xack(stream, group, entry_id)
