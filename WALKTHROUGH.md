# Tomato Live — 20-Minute AI Code Walkthrough Q&A

Concise talking points for the India AI Open Round 2 walkthrough.

## 1. How do you prevent double assignment under concurrent dispatch?
Three layers in **PostgreSQL** (zero in-memory locks, so it works across multiple replicas):
1. **Row lock on order** (`SELECT ... FROM orders WHERE id = $1 FOR UPDATE`) inside `dispatchOrder`.
2. **Atomic capacity reservation** (`UPDATE riders SET load = load + 1 WHERE id = $1 AND load < capacity`) plus DB constraint `CHECK (load >= 0 AND load <= capacity)`.
3. **Partial unique index** `idx_offers_one_live_per_order ON offers(order_id) WHERE status IN ('pending','accepted')`. If two workers somehow race to insert a live offer for the same order, Postgres raises `23505`, the transaction rolls back both the offer and the `riders.load` increment, and the losing worker stops cleanly.

## 2. What happens if a rider accepts an offer right after it timed out?
Both `POST /api/riders/:id/offers/:offerId/accept` and `expireOffer` use **conditional SQL updates** checking status and `expires_at` against Postgres `now()` (single source of clock truth):
- Accept: `UPDATE offers SET status='accepted' WHERE id=$1 AND rider_id=$2 AND status='pending' AND expires_at > now()`.
- Expire: `UPDATE offers SET status='expired' WHERE id=$1 AND status='pending' AND expires_at <= now()`.

Exactly one query gets `rowCount = 1`.
- If the rider was late, `accept` updates 0 rows, re-reads the offer, sees `expired`, and returns `409 OFFER_EXPIRED`.
- If the rider already accepted and retries the same HTTP request, `accept` sees `status = 'accepted'` owned by the same rider and returns `200` idempotently.
- On the expiry path, `riders.load` is decremented **only** when `expireOffer` wins `rowCount = 1`, so capacity is never double-released.

## 3. What if a worker crashes or a delayed BullMQ expiry job is lost?
The 5-second `sweepOnce()` loop in `src/modules/dispatch.ts`:
1. Prunes riders from `riders:geo` whose `riders:last_seen` score is older than `RIDER_OFFLINE_SECONDS`.
2. Finds overdue `pending` offers (`expires_at <= now()`) and runs the same conditional `expireOffer`.
3. Finds stuck `READY` orders with `rider_id IS NULL` and no live `pending`/`accepted` offer, and re-enqueues `dispatch-order`.

## 4. How are duplicate orders and replayed payment webhooks handled?
- **Orders (`POST /api/orders`)**: `UNIQUE (customer_id, idempotency_key)` with `INSERT ... ON CONFLICT DO NOTHING`. First caller returns `201`; parallel or sequential retries with the same canonical SHA-256 `request_hash` return `200` with the same order; same key with a different body returns `409 IDEMPOTENCY_CONFLICT`.
- **Webhooks (`POST /api/payments/webhook`)**: Fastify's raw buffer JSON parser stores exact wire bytes on `req.rawBody`. We verify `HMAC-SHA256(secret, "<t>.<rawBody>")` using `crypto.timingSafeEqual` and reject timestamps older than 5 minutes (`401`). Inside a transaction we insert `event_id` into `payment_events` (`PRIMARY KEY`, `ON CONFLICT DO NOTHING`) — replays return `409 WEBHOOK_REPLAY`. Amount mismatch throws inside the transaction, rolling back `payment_events` so the order isn't poisoned.

## 5. How do high-frequency GPS location writes scale?
Writing rider pings every 2–3 s to Postgres would cause MVCC churn, WAL bloat, and lock contention.
- `POST /api/riders/:id/location` performs **zero Postgres writes**: one Redis pipeline runs `GEOADD riders:geo`, `ZADD riders:last_seen`, and `SMEMBERS riders:geo:active:<riderId>`.
- Only if the rider has active orders does it read cached metadata (`order:track_meta:<orderId>`), compute ETA (`distance * 1.3 / 20 km/h`), and publish to `orders:<orderId>:events` for connected SSE clients.
- At 50k orders/day (~500+ pings/sec peak), Redis handles pipelined writes in memory comfortably with sub-millisecond latency.

## 6. How does SSE tracking avoid leaking connections?
In `src/modules/tracking.ts`, `req.raw.on('close', cleanup)` is registered **before** `sub.connect()`, and `closed` is re-checked after awaiting `connect()`. On disconnect, the heartbeat timer is cleared, listener removed, channel unsubscribed, and duplicate Redis subscriber quit.

## 7. How do you stop the AI support assistant from hallucinating?
`POST /api/support/ask` first verifies order ownership (`canReadOrder`), reads live state from Postgres + rider coordinates from Redis GEO, and classifies the delay deterministically (`PAYMENT_PENDING`, `RESTAURANT_SLOW`, `NO_RIDER_AVAILABLE`, `RIDER_FAR`, `NOT_DELAYED`).
- When `OPENAI_API_KEY` is configured, it runs tool calling (`get_order_status`, `get_rider_eta`) with `temperature: 0` so the model only sees real facts for that caller's order.
- If no API key is set or the LLM times out/fails, it falls back seamlessly to a deterministic template generated from those exact same `facts`, returning `{ answer, delay_reason, facts, source }`.

## 8. Why is rate limiting per-user instead of per-IP?
Evaluation harnesses and mobile NAT gateways send traffic from a single IP. Keying Redis counters on `ratelimit:<actor.id>:<minuteBucket>` protects against single-account abuse without ever throttling the simulator or real users sharing a network.
