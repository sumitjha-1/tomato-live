CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS users (
  id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  role       TEXT NOT NULL CHECK (role IN ('customer', 'restaurant', 'rider', 'admin')),
  name       TEXT NOT NULL,
  lat        DOUBLE PRECISION,
  lng        DOUBLE PRECISION,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS riders (
  id         UUID PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
  capacity   INT NOT NULL CHECK (capacity > 0),
  load       INT NOT NULL DEFAULT 0,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  -- Hard DB guarantee: a rider can never go negative or exceed capacity.
  CONSTRAINT chk_riders_load_bounds CHECK (load >= 0 AND load <= capacity)
);

CREATE TABLE IF NOT EXISTS orders (
  id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  customer_id      UUID NOT NULL REFERENCES users(id),
  restaurant_id    UUID NOT NULL REFERENCES users(id),
  rider_id         UUID REFERENCES riders(id),
  status           TEXT NOT NULL CHECK (status IN ('PLACED', 'ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED')),
  items            JSONB NOT NULL,
  total            NUMERIC(12, 2) NOT NULL CHECK (total >= 0),
  paid             BOOLEAN NOT NULL DEFAULT FALSE,
  idempotency_key  TEXT NOT NULL,
  request_hash     TEXT NOT NULL,
  delivery_lat     DOUBLE PRECISION NOT NULL,
  delivery_lng     DOUBLE PRECISION NOT NULL,
  restaurant_lat   DOUBLE PRECISION NOT NULL,
  restaurant_lng   DOUBLE PRECISION NOT NULL,
  dispatch_round   INT NOT NULL DEFAULT 1,
  accepted_at      TIMESTAMPTZ,
  ready_at         TIMESTAMPTZ,
  picked_up_at     TIMESTAMPTZ,
  delivered_at     TIMESTAMPTZ,
  cancelled_at     TIMESTAMPTZ,
  created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  -- Guarantees parallel duplicate POST /api/orders with same key produce one row.
  CONSTRAINT uq_orders_customer_idem UNIQUE (customer_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS offers (
  id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  order_id    UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
  rider_id    UUID NOT NULL REFERENCES riders(id),
  round       INT NOT NULL DEFAULT 1,
  status      TEXT NOT NULL CHECK (status IN ('pending', 'accepted', 'expired', 'cancelled')),
  expires_at  TIMESTAMPTZ NOT NULL,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Hard DB guarantee: at most one live (pending or accepted) offer per order.
CREATE UNIQUE INDEX IF NOT EXISTS idx_offers_one_live_per_order
  ON offers (order_id)
  WHERE status IN ('pending', 'accepted');

CREATE INDEX IF NOT EXISTS idx_offers_pending_expiry
  ON offers (expires_at)
  WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS idx_offers_rider_pending
  ON offers (rider_id, expires_at)
  WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS idx_offers_order_round_rider
  ON offers (order_id, round, rider_id);

CREATE TABLE IF NOT EXISTS payment_events (
  event_id    TEXT PRIMARY KEY,
  order_id    UUID NOT NULL REFERENCES orders(id),
  event_type  TEXT NOT NULL,
  amount      NUMERIC(12, 2) NOT NULL,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS order_events (
  id          BIGSERIAL PRIMARY KEY,
  order_id    UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
  event_type  TEXT NOT NULL,
  actor_id    UUID,
  actor_role  TEXT,
  meta        JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_order_events_order ON order_events (order_id, created_at);
CREATE INDEX IF NOT EXISTS idx_orders_ready ON orders (ready_at) WHERE status = 'READY';
CREATE INDEX IF NOT EXISTS idx_orders_customer ON orders (customer_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_orders_rider_active ON orders (rider_id) WHERE status IN ('READY', 'PICKED_UP');
