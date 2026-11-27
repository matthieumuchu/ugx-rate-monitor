# UGX rate monitor

An event-driven service that tracks how far the Ugandan shilling's peer-to-peer
USDT rate sits above the USD/UGX reference rate, and serves the result over an API.

In Uganda the price people actually pay for dollars through USDT P2P adverts
runs above the mid-market rate. This project measures that gap continuously:
it collects both rates, stores every observation, and computes the premium for
each collection cycle.

## Architecture

```
 rate providers                Redis Stream                 Postgres
┌──────────────┐  events   ┌───────────────┐  events   ┌──────────────────┐
│ reference API│──┐        │               │           │ rate_observations│
│ Binance P2P  │──┼─▶ fetcher ──▶ "rates" ──▶ consumer ─▶ spread_snapshots │
│ (or demo)    │──┘        │               │           └────────┬─────────┘
└──────────────┘           └───────────────┘                    │ read only
                                                              API (FastAPI)
```

Three small services, one Docker image:

| Service | Does | Never touches |
| --- | --- | --- |
| `fetcher` | Calls every provider at the same time, publishes one event per price | the database |
| `consumer` | Reads events, stores them, computes one spread snapshot per cycle | the providers |
| `api` | Serves the stored data over HTTP | Redis and the providers |

The stream between fetcher and consumer means either side can stop, restart or
be replaced without the other noticing. Events wait in the stream until read.

## Run it

```bash
docker compose up --build
```

Then open http://localhost:8000/docs. By default it runs on synthetic demo
rates, so no internet access or API keys are needed.

To use live data, check the providers respond from your network first, then switch:

```bash
pip install -e .
python -m ratemonitor.check_sources reference binance_p2p
SOURCES=reference,binance_p2p docker compose up --build
```

## API

| Endpoint | Returns |
| --- | --- |
| `GET /health` | `{"status": "ok"}` if the database answers |
| `GET /rates/latest` | newest price for each source and side |
| `GET /spread/latest` | newest spread snapshot |
| `GET /spread/history?hours=24&limit=500` | snapshots in the window, oldest first |
| `GET /alerts/premium?threshold_pct=2.0` | whether the premium is at or above the threshold |

```json
{
  "observed_at": "2026-11-25T12:27:02.638394+00:00",
  "reference": "3696.200000",
  "p2p_buy": "3733.710000",
  "p2p_sell": "3718.700000",
  "p2p_mid": "3726.205000",
  "premium_pct": "0.8118",
  "p2p_spread_pct": "0.4028"
}
```

Prices are JSON strings on purpose, so no client rounds them as floats.
(The sample above is from the demo source: the numbers are synthetic.)

## Tests

```bash
pip install -e ".[dev]"
pytest -m "not integration"     # 56 tests, in-memory Redis and SQLite, about a second
docker compose up -d redis postgres
pytest -m integration           # the pipeline on real Redis and Postgres
```

CI (GitHub Actions) runs lint, both test sets and a Docker build on every push.

## Design decisions

- **At-least-once delivery, idempotent writes.** The consumer acknowledges an
  event only after the database commit. A crash in between means the event is
  delivered again, and a `UNIQUE` constraint plus `ON CONFLICT DO NOTHING`
  makes the second write a no-op.
- **One snapshot per fetch cycle.** Events from one cycle share a `batch_id`,
  so a snapshot never mixes a new buy price with an old sell price.
- **Median of the top adverts**, so a single outlying P2P advert cannot move the rate.
- **`Decimal` end to end.** Prices are never floats: strings in the stream,
  `NUMERIC` in Postgres, strings in JSON.
- **A failing provider degrades, it does not stop the system.** The other
  sources still publish, and a recent reference rate is reused within a
  freshness window.

## What I would change at 100 times the load

- Redis Streams to Kafka once several teams consume the events or days of replay are needed.
- Alembic migrations in place of `create_all`.
- Partition `rate_observations` by month and add a retention policy.
- A dead-letter stream for malformed events, where today they are logged and skipped.
- Metrics (consumer lag, provider error rate) and an alert when lag grows.
- Leader election for the fetcher, where today it is pinned to one replica.

## Data sources and limits

- Reference rate: [ExchangeRate-API open endpoint](https://www.exchangerate-api.com/docs/free)
  (rates by ExchangeRate-API). It is a mid-market rate updated once a day, not
  the Bank of Uganda official rate.
- P2P rate: the advert search endpoint the Binance P2P web page calls. It is
  not a documented public API and can change without notice.
- This is a monitoring and learning project, not trading advice.

A part-by-part explanation of the code is in [docs/WALKTHROUGH.md](docs/WALKTHROUGH.md).
