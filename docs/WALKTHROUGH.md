# Walkthrough: every part, and how to explain it

Read this with the code open. Each section says what the file does, why it is
built that way, and the question an interviewer is likely to ask about it.

## The one-minute version

> "It measures the gap between Uganda's USDT peer-to-peer dollar rate and the
> mid-market rate. A fetcher pulls prices from the providers concurrently and
> publishes each one as an event to a Redis Stream. A separate consumer reads
> the events and builds a Postgres data model: the raw observations and a
> computed spread per cycle. A FastAPI service reads that model. Delivery is
> at-least-once and the writes are idempotent, so a crash never loses or
> duplicates data."

Everything below is the detail behind those five sentences.

## Follow one price through the system

1. `fetcher.fetch_all` calls every source's `fetch()` at once with `asyncio.gather`.
2. Each source returns `RateEvent` objects. The fetcher stamps one `batch_id` on all of them.
3. `stream.publish` appends each event to the Redis stream with `XADD`.
4. `consumer.drain` receives the entries with `XREADGROUP`.
5. `consumer.handle_message` rebuilds the event, and in one database transaction
   stores it and, if the cycle is complete, writes a spread snapshot.
6. The consumer sends `XACK`. Only now does Redis consider the entry done.
7. `api.py` answers HTTP requests by reading the two tables.

## File by file

### `config.py`
All settings come from environment variables, read once into a frozen
dataclass. No other file reads `os.environ`.
*Why:* the same image runs anywhere by changing variables (the twelve-factor
idea), and tests can construct `Settings(...)` directly.

### `events.py`
`RateEvent` is the single message type. It is frozen (immutable), validates
itself, and converts to and from the string map a stream entry holds.
- `event_id` is created by the producer, not the database. That is what lets
  the consumer recognise a redelivered event.
- `price` is a `Decimal` and travels as a string. `0.1 + 0.2 != 0.3` in floats,
  and money code must not inherit that.
- `observed_at` must be timezone-aware. Naive timestamps are rejected.

*Likely question:* "Why not just send JSON?" A stream entry is already a
field map, so a flat event needs no extra encoding. With nested data I would
put one JSON field in the entry and add a schema version.

### `sources/`
`base.py` defines a `Protocol`: anything with a `name` and an async `fetch()`
is a source. The fetcher depends on that shape only.
- `reference.py` reads USD/UGX from a free API.
- `binance_p2p.py` asks for BUY and SELL adverts concurrently and takes the
  **median** of each side. The mean would be dragged by one extreme advert.
- `demo.py` produces synthetic prices so everything runs offline.

Every source receives its `httpx.AsyncClient` from outside (dependency
injection). In tests the client has a fake transport, so no test touches the
network.

*Likely question:* "How do you add a provider?" One new class with `fetch()`,
one line in `build_sources`. Nothing downstream changes, because downstream
only sees events.

### `fetcher.py`
`fetch_all` uses `asyncio.gather(..., return_exceptions=True)`. Without that
flag, one failing provider would cancel the whole cycle. With it, failures
come back as values, get logged, and the rest are published.

Events are sorted so the reference rate is published first. By the time the
second P2P price arrives, the consumer already has everything for that cycle.

*Likely question:* "asyncio, threads or processes?" The work here is waiting
on the network (I/O-bound), which is what asyncio is for: one thread, many
requests in flight. Threads suit blocking libraries. Processes suit CPU-heavy
work, because of the GIL.

### `stream.py`
Four Redis commands:

| Command | Meaning |
| --- | --- |
| `XADD` | append an entry; `MAXLEN ~ 10000` caps memory |
| `XGROUP CREATE` | create a consumer group: a shared, remembered reading position |
| `XREADGROUP` | give this consumer entries no one in the group has had; `>` means new, `0` means "mine but unacknowledged" |
| `XACK` | mark an entry processed |

A consumer group is what makes scaling possible: two consumers in one group
split the entries between them, and Redis tracks which consumer holds what.

### `models.py`
Two tables.
- `rate_observations`: one row per event, append-only. `event_id` is `UNIQUE`.
- `spread_snapshots`: one row per fetch cycle. `batch_id` is `UNIQUE`.

Raw facts and derived numbers are kept apart. If the spread formula changes,
the snapshots can be rebuilt from the observations.

The index on `(source, side, observed_at)` serves the "latest price per source
and side" query.

### `spread.py`
Pure arithmetic, no I/O:
- `p2p_mid = (buy + sell) / 2`
- `premium_pct = (p2p_mid − reference) / reference × 100`
- `p2p_spread_pct = (buy − sell) / p2p_mid × 100`

Worked example: reference 3700, buy 3780, sell 3720 gives mid 3750, premium
1.3514%, spread 1.6%. The tests check exactly these numbers.

### `consumer.py`
The part to know best.

- `store_event` runs `INSERT ... ON CONFLICT (event_id) DO NOTHING` and reports
  whether a row was actually inserted.
- `maybe_snapshot` writes a snapshot when the cycle has a buy, a sell and a
  reference. Buy and sell must be from the same cycle. The reference may be an
  earlier one if it is still inside the freshness window, since it moves about
  once a day and its provider can miss a cycle.
- `handle_message` wraps both in **one transaction**.
- `drain` acknowledges **after** the commit.
- `run_forever` first drains pending entries (left by a crash), then waits for new ones.

**The delivery guarantee.** There are two possible orders:

| Order | If the process dies in between | Result |
| --- | --- | --- |
| ack, then write | event acknowledged but never stored | data lost (at-most-once) |
| write, then ack | event stored but not acknowledged, so redelivered | duplicate attempt (at-least-once) |

The project uses the second and makes the duplicate harmless with the unique
constraint. At-least-once delivery plus idempotent processing gives the effect
of exactly-once.

**Malformed events** are logged and acknowledged. They will never become
valid, and leaving them unacknowledged would have them retried forever.

*Likely question:* "What if two consumers get the same event?" Within a group
Redis gives an entry to one consumer. If it happens anyway (a redelivery
overlapping a slow first attempt), both inserts race and the database lets
exactly one win.

### `api.py`
A read-only FastAPI app built by `create_app`, so tests can pass in their own
database session factory.
- Sessions come from a dependency (`Depends`), one per request.
- Response models are Pydantic classes; `Decimal` fields serialise as strings.
- Query parameters are validated (`hours` between 1 and 2160, and so on); bad
  values get a 422 without reaching the database.
- With no data yet, the spread endpoints return 404 and the list endpoints return `[]`.

This is the read side of a CQRS-style split: the consumer owns writes, the
API only reads. They scale and fail independently.

### `check_sources.py`
A one-off command that fetches from the live providers and prints the result.
Run it before switching `SOURCES` to live.

## The tests

| File | Proves |
| --- | --- |
| `test_events.py` | events survive the round trip; bad prices, sides and timestamps are rejected |
| `test_spread.py` | the formulas, with hand-checked numbers; the median ignores an outlier |
| `test_sources.py` | each provider's response is parsed; error payloads and odd shapes raise |
| `test_fetcher.py` | one failing source does not stop the others; one batch id per cycle |
| `test_consumer.py` | idempotency, one snapshot per cycle, out-of-order arrival, stale reference refused, crash recovery |
| `test_api.py` | every endpoint, the empty state, parameter validation, and the whole pipeline end to end |
| `test_integration.py` | the same pipeline on real Redis and Postgres, including a replay of the full stream |

Unit tests use `fakeredis` and in-memory SQLite, so they run in about a second
with nothing installed. The integration test exists because SQLite and
Postgres differ (types, `ON CONFLICT`, time zones), and the fake Redis is not
the real one.

*Likely question:* "How do you test code that calls an external API?" Inject
the HTTP client, give it a fake transport in tests, and assert on both the
request sent and the parsing of the response. Keep one real-network check
outside the test suite (`check_sources`).

## Packaging

- **`Dockerfile`**: one slim image, non-root user. The three services are the
  same image with different commands.
- **`docker-compose.yml`**: Redis, Postgres and the three services. Health
  checks make the services wait until Redis and Postgres are ready.
- **`.github/workflows/ci.yml`**: lint, unit tests, integration test against
  service containers, Docker build.
- **`k8s/rate-monitor.yaml`**: three Deployments and a Service. The fetcher is
  pinned to one replica (two would publish every price twice); consumer and
  API run two each. Connection strings come from a Secret.

## Questions you should be able to answer

**Why Redis Streams and not Kafka?**
Same model (an append-only log with consumer groups) at a fraction of the
operational weight, which fits one producer and one consumer group. Kafka
earns its place with many consumers, long retention and replay at scale.

**Why a stream at all? The fetcher could write to Postgres directly.**
Decoupling. The fetcher keeps working when the database is down, new consumers
(an alerting service, say) can be added without touching the fetcher, and the
write logic can be changed and redeployed while events queue.

**What happens if Postgres is down?**
The consumer's write fails, nothing is acknowledged, and the process exits and
is restarted. Events stay in the stream and are processed once Postgres is back.

**What happens if Redis is down?**
The fetcher cannot publish, so those cycles are lost: there is no local
buffer. The API still serves everything already stored. With Redis persistence
off, a Redis restart also loses unread events; production would enable AOF.

**What do isolation levels have to do with this?**
The consumer relies on the unique constraint, not on the isolation level, so
it is correct under Postgres's default READ COMMITTED. Had it done "SELECT to
check, then INSERT", two concurrent consumers could both see "not there" and
both insert. The constraint makes the database the arbiter.

**What are the known limits?**
The stream is capped at about 10,000 entries, so a consumer that is down for
a very long time loses the oldest unread events. Tables are created with
`create_all`, with no migrations. Malformed events are dropped after logging.
There are no metrics. The P2P endpoint is unofficial.

## Make it yours before an interview

1. Run `docker compose up --build`, then `docker compose kill consumer`, wait
   a minute, `docker compose up -d consumer`, and watch it catch up with no
   gaps in `/spread/history`.
2. Break something on purpose: remove `on_conflict_do_nothing` from
   `store_event` and see which tests fail and why.
3. Add a third source yourself (another P2P venue). It is the fastest way to
   prove you understand the seams.
4. Run it on live data for a few days and put a real chart of the premium in the README.
