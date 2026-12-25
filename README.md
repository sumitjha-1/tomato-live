# Tomato Live — Order Dispatch & Live Tracking Backend

Backend built for **India AI Open, Round 2** using **Node.js + TypeScript + Fastify + PostgreSQL + Redis + BullMQ**.
Everything runs in one deployable process (HTTP API + BullMQ worker + 5 s recovery sweeper).

## Architecture

```text
  Client / Simulator (Customer, Restaurant, Rider, Eval)
                          |
                          v
        +-----------------------------------+
        |   Fastify API (JWT + Rate Limit)  |
        |   Orders | Webhooks | SSE | AI    |
        +----+------------+------------+----+
             |            |            |
     orders/offers   GEO/pub-sub    BullMQ jobs
             |            |            |
             v            v            v
        +----------+  +-------+  +-----------+
        | Postgres |  | Redis |  |  Worker   |
        | (source  |  | GEO,  |  | + 5s      |
        | of truth)|  | SSE   |  |  Sweeper  |
        +----------+  +-------+  +-----------+
```

## Setup

### 1. Docker Compose (recommended)
```bash
cp .env.example .env
docker compose up --build
```
API: `http://localhost:3000` | OpenAPI docs: `http://localhost:3000/docs` | Health: `http://localhost:3000/health`

### 2. Local Node.js (requires running Postgres & Redis)
```bash
npm install
cp .env.example .env
# Edit DATABASE_URL and REDIS_URL in .env
npm run dev
```

### 3. Tests & Simulator
```bash
npm run typecheck
npm run build
npm test                                  # Unit + route + concurrency contract tests
RUN_INTEGRATION=true npm test             # Real Postgres + Redis race tests (requires DB/Redis env)
npm run simulator -- --url http://127.0.0.1:3000 --riders 100 --orders 200
```

## Environment Variables

| Variable | Default | Description |
| --- | --- | --- |
| `PORT` | `3000` | HTTP server port |
| `DATABASE_URL` | `postgres://postgres:postgres@localhost:5432/tomato_live` | PostgreSQL connection URL |
| `REDIS_URL` | `redis://localhost:6379` | Redis connection URL (also used by BullMQ) |
| `JWT_SECRET` | dev fallback (change in prod) | Secret for signing/verifying actor JWTs |
| `WEBHOOK_SECRET` | `whsec_aiopen_r2_test` | HMAC-SHA256 secret for payment webhooks |
| `EVAL_MODE` | `false` | Enables `POST /api/eval/actors` only when `true` |
| `DISPATCH_RADIUS_KM` | `5` | Initial rider search radius (widens 2x during surge) |
| `OFFER_TTL_SECONDS` | `30` | Seconds before an unaccepted offer expires |
| `RIDER_OFFLINE_SECONDS` | `60` | Stale GPS ping cutoff for pruning offline riders |
| `SWEEPER_INTERVAL_MS` | `5000` | Interval for overdue-offer/stuck-order/offline-rider recovery |
| `RATE_LIMIT_PER_MIN` | `1200` | Per-user Redis rate limit (never per-IP) |
| `OPENAI_API_KEY` | empty | Optional OpenAI-compatible key for AI support (falls back to grounded template) |

## API Contract

| Method & Path | Auth | Purpose |
| --- | --- | --- |
| `GET /health` | None | Liveness probe (`{ status, eval_mode }`) |
| `GET /docs` | None | Interactive OpenAPI 3.0.3 Swagger UI |
| `GET /api/me` | JWT | Returns authenticated `{ id, role }` actor |
| `POST /api/eval/actors` | None (`EVAL_MODE=true` only) | Seeds riders/restaurants/customers with JWTs |
| `POST /api/orders` | Customer / Admin + `Idempotency-Key` | Creates order idempotently (`201` first, `200` retry, `409` body mismatch) |
| `GET /api/orders/:id` | Owner / Admin | Returns order JSON (always includes `id`, `status`, `total`) |
| `POST /api/orders/:id/status` | Role-scoped | Enforces `PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED` + `CANCELLED` rules |
| `POST /api/payments/webhook` | `X-Signature` HMAC-SHA256 | Verifies `t=<unix>,v1=<hex>` on raw bytes, rejects replays (`409`), sets `paid=true` |
| `POST /api/riders/:id/location` | Rider owner / Admin | Writes GPS ping to Redis GEO + `riders:last_seen` (zero Postgres writes) |
| `GET /api/riders/:id/offers` | Rider owner / Admin | Returns `{ "offers": [{ "offer_id", "order_id" }] }` |
| `POST /api/riders/:id/offers/:offerId/accept` | Rider owner / Admin | Atomically accepts live offer (idempotent `200` on repeat, `409` after expiry) |
| `GET /api/orders/:id/track` | Customer owner / Admin (`Bearer` or `?token=`) | SSE live tracking stream (`snapshot`, `location`, `status`, `payment`, 15 s heartbeat) |
| `POST /api/support/ask` | Order owner / Admin | Grounded AI support with delay classification (`PAYMENT_PENDING`, `RESTAURANT_SLOW`, `NO_RIDER_AVAILABLE`, `RIDER_FAR`, `NOT_DELAYED`) |

All errors follow one shape:
```json
{ "error": { "code": "CODE", "message": "Human readable message", "details": null } }
```

## Live Tracking (SSE) Example

```bash
curl -N "http://localhost:3000/api/orders/<ORDER_ID>/track?token=<CUSTOMER_JWT>"
```

On connect the server emits an `event: snapshot` payload containing the order, latest rider coordinates from Redis GEO, and ETA (`distance_km`, `eta_minutes`). Subsequent rider pings and order status transitions arrive immediately over Redis pub/sub, with a `: heartbeat` comment every 15 seconds.

## Key Design Decisions & Assumptions

1. **Postgres enforces concurrency invariants, never in-memory locks:**
   - Partial unique index `idx_offers_one_live_per_order ON offers(order_id) WHERE status IN ('pending','accepted')` prevents double assignment even across multiple API/worker replicas.
   - `CHECK (load >= 0 AND load <= capacity)` plus atomic `UPDATE riders SET load = load + 1 WHERE id = $1 AND load < capacity` prevents over-capacity assignment.
   - `UNIQUE (customer_id, idempotency_key)` + canonical SHA-256 `request_hash` handles parallel duplicate order creation.
   - `payment_events.event_id PRIMARY KEY` rejects webhook replays atomically.
2. **Flat actor identity:** `riders.id` is a foreign key referencing `users.id`, so JWT `sub` matches `riders.id` directly with no extra lookup join.
3. **Dispatch never runs inside HTTP requests:** `POST /api/orders/:id/status` commits `READY`, then enqueues a BullMQ `dispatch-order` job.
4. **How location writes scale (50k orders/day math):**
   - 50,000 orders/day with ~25 min average active delivery and 1 ping/3 s ≈ **~500 pings/sec peak** (more with idle online riders).
   - Writing every ping to Postgres would cause constant MVCC dead tuples, WAL amplification, and B-tree/GiST churn.
   - Instead, each `POST /api/riders/:id/location` runs a single pipelined Redis batch (`GEOADD riders:geo`, `ZADD riders:last_seen`, `SMEMBERS rider:active:<id>`) and publishes ETA updates only to active orders' pub/sub channels. Redis easily handles 50k+ pipelined ops/sec in memory; Postgres only stores durable order/offer/event state.
5. **Bonus features built:**
   - **Order batching:** Riders default to `capacity = 2`, allowing two concurrent orders without breaking atomic capacity guards.
   - **Surge-aware dispatch:** When waiting `READY` backlog ≥ 20, `dispatchOrder` automatically widens `DISPATCH_RADIUS_KM` by 2x.
   - **Per-user rate limiting:** Redis fixed-minute bucket keyed by `actor.id` (never by IP, so load tests/eval simulators from one IP are never falsely throttled).
   - **Recovery sweeper:** Every 5 s prunes offline riders, expires overdue offers, and requeues stuck `READY` orders with no live offer.
6. **Assumptions:**
   - ETA uses Haversine distance × `1.3` road factor at `20 km/h` average city speed (`rider -> restaurant -> customer` before `PICKED_UP`, `rider -> customer` after).
   - When `OPENAI_API_KEY` is omitted, `/api/support/ask` falls back to a deterministic template built strictly from the exact same database/Redis facts.

## Environment Notes

- `tests/phase1.test.ts`, `tests/phase2.test.ts`, `tests/phase3_dispatch.test.ts`, and `tests/phase4_5.test.ts` run without external services using isolated contract mocks.
- `tests/integration.test.ts` and `scripts/simulator.ts` require a live PostgreSQL + Redis instance (e.g., `docker compose up --build` or cloud-managed `DATABASE_URL` + `REDIS_URL`).
