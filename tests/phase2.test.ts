import crypto from 'node:crypto';
import { describe, expect, it, vi } from 'vitest';
import { signToken } from '../src/auth.js';
import { loadConfig } from '../src/config.js';
import type { Db } from '../src/db.js';
import type { OrderRow } from '../src/modules/orders.js';
import { signWebhookPayload, verifyWebhookSignature } from '../src/modules/payments.js';
import type { RedisBundle } from '../src/redis.js';
import { buildApp } from '../src/server.js';

interface TestStore {
  users: Map<string, { id: string; role: string; lat: number; lng: number }>;
  riders: Map<string, { id: string; load: number; capacity: number }>;
  orders: Map<string, OrderRow>;
  offers: Map<string, { id: string; order_id: string; rider_id: string; status: string }>;
  paymentEvents: Set<string>;
}

function makeFakeDb() {
  const store: TestStore = {
    users: new Map(),
    riders: new Map(),
    orders: new Map(),
    offers: new Map(),
    paymentEvents: new Set(),
  };

  const query = vi.fn(async (sql: string, params: unknown[] = []) => {
    const s = sql.replace(/\s+/g, ' ').trim();

    if (s.startsWith("SELECT id, lat, lng FROM users WHERE id = $1 AND role = 'restaurant'")) {
      const u = store.users.get(String(params[0]));
      return u && u.role === 'restaurant' ? { rows: [u], rowCount: 1 } : { rows: [], rowCount: 0 };
    }
    if (s.startsWith('SELECT id, lat, lng FROM users WHERE id = $1')) {
      const u = store.users.get(String(params[0]));
      return u ? { rows: [u], rowCount: 1 } : { rows: [], rowCount: 0 };
    }
    if (s.startsWith('INSERT INTO orders (')) {
      const [customer_id, restaurant_id, itemsJson, total, idempotency_key, request_hash, dLat, dLng, rLat, rLng] = params;
      for (const o of store.orders.values()) {
        if (o.customer_id === customer_id && o.idempotency_key === idempotency_key) {
          return { rows: [], rowCount: 0 };
        }
      }
      const now = new Date().toISOString();
      const order: OrderRow = {
        id: crypto.randomUUID(),
        customer_id: String(customer_id),
        restaurant_id: String(restaurant_id),
        rider_id: null,
        status: 'PLACED',
        items: JSON.parse(String(itemsJson)),
        total: Number(total),
        paid: false,
        idempotency_key: String(idempotency_key),
        request_hash: String(request_hash),
        delivery_lat: Number(dLat),
        delivery_lng: Number(dLng),
        restaurant_lat: Number(rLat),
        restaurant_lng: Number(rLng),
        dispatch_round: 1,
        accepted_at: null,
        ready_at: null,
        picked_up_at: null,
        delivered_at: null,
        cancelled_at: null,
        created_at: now,
        updated_at: now,
      };
      store.orders.set(order.id, order);
      return { rows: [order], rowCount: 1 };
    }
    if (s.startsWith('SELECT * FROM orders WHERE customer_id = $1 AND idempotency_key = $2')) {
      const found = [...store.orders.values()].find(
        (o) => o.customer_id === params[0] && o.idempotency_key === params[1],
      );
      return found ? { rows: [found], rowCount: 1 } : { rows: [], rowCount: 0 };
    }
    if (s.startsWith('SELECT * FROM orders WHERE id = $1')) {
      const o = store.orders.get(String(params[0]));
      return o ? { rows: [o], rowCount: 1 } : { rows: [], rowCount: 0 };
    }
    if (s.startsWith('SELECT id, total, status FROM orders WHERE id = $1 FOR UPDATE')) {
      const o = store.orders.get(String(params[0]));
      return o ? { rows: [{ id: o.id, total: String(o.total), status: o.status }], rowCount: 1 } : { rows: [], rowCount: 0 };
    }
    if (s.startsWith('INSERT INTO payment_events')) {
      const eventId = String(params[0]);
      if (store.paymentEvents.has(eventId)) return { rows: [], rowCount: 0 };
      store.paymentEvents.add(eventId);
      return { rows: [{ event_id: eventId }], rowCount: 1 };
    }
    if (s.startsWith('UPDATE orders SET paid = TRUE')) {
      const o = store.orders.get(String(params[0]));
      if (!o) return { rows: [], rowCount: 0 };
      o.paid = true;
      return { rows: [o], rowCount: 1 };
    }
    if (s.startsWith("UPDATE orders SET status = 'ACCEPTED'")) {
      const o = store.orders.get(String(params[0]));
      if (!o || o.status !== 'PLACED' || !o.paid) return { rows: [], rowCount: 0 };
      o.status = 'ACCEPTED';
      o.accepted_at = new Date().toISOString();
      return { rows: [o], rowCount: 1 };
    }
    if (s.startsWith("UPDATE orders SET status = 'READY'")) {
      const o = store.orders.get(String(params[0]));
      if (!o || o.status !== 'ACCEPTED') return { rows: [], rowCount: 0 };
      o.status = 'READY';
      o.ready_at = new Date().toISOString();
      return { rows: [o], rowCount: 1 };
    }
    if (s.startsWith("UPDATE orders SET status = 'PICKED_UP'")) {
      const o = store.orders.get(String(params[0]));
      if (!o || o.status !== 'READY' || o.rider_id !== params[1]) return { rows: [], rowCount: 0 };
      o.status = 'PICKED_UP';
      o.picked_up_at = new Date().toISOString();
      return { rows: [o], rowCount: 1 };
    }
    if (s.startsWith("UPDATE orders SET status = 'DELIVERED'")) {
      const o = store.orders.get(String(params[0]));
      if (!o || o.status !== 'PICKED_UP' || o.rider_id !== params[1]) return { rows: [], rowCount: 0 };
      o.status = 'DELIVERED';
      o.delivered_at = new Date().toISOString();
      return { rows: [o], rowCount: 1 };
    }
    if (s.startsWith("UPDATE orders SET status = 'CANCELLED'")) {
      const o = store.orders.get(String(params[0]));
      if (!o || !['PLACED', 'ACCEPTED', 'READY'].includes(o.status)) return { rows: [], rowCount: 0 };
      o.status = 'CANCELLED';
      o.cancelled_at = new Date().toISOString();
      return { rows: [o], rowCount: 1 };
    }
    if (s.startsWith("UPDATE offers SET status = 'cancelled'")) {
      const rows: Array<{ rider_id: string }> = [];
      for (const f of store.offers.values()) {
        if (f.order_id === params[0] && (f.status === 'pending' || f.status === 'accepted')) {
          f.status = 'cancelled';
          rows.push({ rider_id: f.rider_id });
        }
      }
      return { rows, rowCount: rows.length };
    }
    if (s.startsWith('UPDATE riders SET load = GREATEST(load - 1, 0)')) {
      const r = store.riders.get(String(params[0]));
      if (r) r.load = Math.max(0, r.load - 1);
      return { rows: [], rowCount: r ? 1 : 0 };
    }
    if (s.startsWith('INSERT INTO order_events')) {
      return { rows: [], rowCount: 1 };
    }
    throw new Error(`Unhandled SQL in phase2 mock: ${s}`);
  });

  // Snapshot-rollback withTx so thrown errors undo mutations just like Postgres.
  const withTx = vi.fn(async (fn: (client: { query: typeof query }) => Promise<unknown>) => {
    const snap: TestStore = {
      users: new Map(store.users),
      riders: new Map([...store.riders.entries()].map(([k, v]) => [k, { ...v }])),
      orders: new Map([...store.orders.entries()].map(([k, v]) => [k, { ...v }])),
      offers: new Map([...store.offers.entries()].map(([k, v]) => [k, { ...v }])),
      paymentEvents: new Set(store.paymentEvents),
    };
    try {
      return await fn({ query });
    } catch (err) {
      store.users = snap.users;
      store.riders = snap.riders;
      store.orders = snap.orders;
      store.offers = snap.offers;
      store.paymentEvents = snap.paymentEvents;
      throw err;
    }
  });

  const db: Db = {
    pool: {} as Db['pool'],
    query: query as unknown as Db['query'],
    withTx: withTx as unknown as Db['withTx'],
    runSchema: vi.fn(async () => {}),
    close: vi.fn(async () => {}),
  };

  return { db, store };
}

function makeMockRedis() {
  const published: Array<{ channel: string; payload: string }> = [];
  const pipeOps: string[] = [];
  const makePipe = () => {
    const p = {
      sadd: () => {
        pipeOps.push('sadd');
        return p;
      },
      srem: () => {
        pipeOps.push('srem');
        return p;
      },
      set: () => {
        pipeOps.push('set');
        return p;
      },
      del: () => {
        pipeOps.push('del');
        return p;
      },
      exec: async () => [],
    };
    return p;
  };
  const redis: RedisBundle = {
    client: {
      pipeline: makePipe,
      publish: vi.fn(async (channel: string, payload: string) => {
        published.push({ channel, payload });
        return 1;
      }),
    } as unknown as RedisBundle['client'],
    subscriber: {} as RedisBundle['subscriber'],
    connectionOptions: { url: 'redis://localhost:6379', maxRetriesPerRequest: null },
    close: vi.fn(async () => {}),
  };
  return { redis, published };
}

describe('Phase 2: idempotent orders, state machine, HMAC webhooks', () => {
  const jwtSecret = 'test_secret_key_for_phase_2_tests';
  const webhookSecret = 'whsec_aiopen_r2_test';
  const custId = '11111111-1111-1111-1111-111111111111';
  const otherCustId = '22222222-2222-2222-2222-222222222222';
  const restId = '33333333-3333-3333-3333-333333333333';
  const riderId = '44444444-4444-4444-4444-444444444444';
  const adminId = '55555555-5555-5555-5555-555555555555';

  const setup = async () => {
    const config = loadConfig({
      NODE_ENV: 'test',
      JWT_SECRET: jwtSecret,
      WEBHOOK_SECRET: webhookSecret,
      EVAL_MODE: 'false',
    });
    const { db, store } = makeFakeDb();
    store.users.set(custId, { id: custId, role: 'customer', lat: 28.61, lng: 77.21 });
    store.users.set(otherCustId, { id: otherCustId, role: 'customer', lat: 28.62, lng: 77.22 });
    store.users.set(restId, { id: restId, role: 'restaurant', lat: 28.615, lng: 77.215 });
    store.users.set(riderId, { id: riderId, role: 'rider', lat: 28.616, lng: 77.216 });
    store.riders.set(riderId, { id: riderId, load: 0, capacity: 2 });

    const { redis, published } = makeMockRedis();
    const enqueueDispatch = vi.fn(async () => {});
    const app = await buildApp({
      config,
      db,
      redis,
      dispatch: {
        enqueueDispatch,
        enqueueExpire: vi.fn(async () => {}),
        dispatchOrder: vi.fn(async () => ({ offered: false })),
        expireOffer: vi.fn(async () => ({ expired: false })),
        sweepOnce: vi.fn(async () => ({ prunedRiders: 0, expiredOffers: 0, requeuedOrders: 0 })),
        close: vi.fn(async () => {}),
      },
    });

    const tokens = {
      customer: signToken({ id: custId, role: 'customer' }, jwtSecret),
      otherCustomer: signToken({ id: otherCustId, role: 'customer' }, jwtSecret),
      restaurant: signToken({ id: restId, role: 'restaurant' }, jwtSecret),
      rider: signToken({ id: riderId, role: 'rider' }, jwtSecret),
      admin: signToken({ id: adminId, role: 'admin' }, jwtSecret),
    };

    return { app, store, published, enqueueDispatch, tokens };
  };

  it('verifies HMAC webhook signatures and rejects stale/tampered headers', () => {
    const body = JSON.stringify({ id: 'evt_1', type: 'payment.succeeded', data: { order_id: restId, amount: 100 } });
    const now = 1_700_000_000;
    const header = signWebhookPayload(body, now, webhookSecret);

    expect(verifyWebhookSignature(header, Buffer.from(body), webhookSecret, now)).toBe(true);
    expect(verifyWebhookSignature(header, Buffer.from(body + ' '), webhookSecret, now)).toBe(false);
    expect(verifyWebhookSignature(header, Buffer.from(body), webhookSecret, now + 301)).toBe(false);
    expect(verifyWebhookSignature('t=123,v1=deadbeef', Buffer.from(body), webhookSecret, 123)).toBe(false);
  });

  it('handles idempotent creation, parallel duplicates, and body mismatch 409', async () => {
    const { app, store, tokens } = await setup();
    const payload = {
      restaurant_id: restId,
      items: [{ name: 'Paneer Roll', qty: 2, price: 150 }],
    };

    const [r1, r2] = await Promise.all([
      app.inject({
        method: 'POST',
        url: '/api/orders',
        headers: { authorization: `Bearer ${tokens.customer}`, 'idempotency-key': 'idem-key-1' },
        payload,
      }),
      app.inject({
        method: 'POST',
        url: '/api/orders',
        headers: { authorization: `Bearer ${tokens.customer}`, 'idempotency-key': 'idem-key-1' },
        payload,
      }),
    ]);

    expect(new Set([r1.statusCode, r2.statusCode])).toEqual(new Set([200, 201]));
    expect(r1.json().id).toBe(r2.json().id);
    expect(r1.json().total).toBe(300);
    expect(store.orders.size).toBe(1);

    const conflict = await app.inject({
      method: 'POST',
      url: '/api/orders',
      headers: { authorization: `Bearer ${tokens.customer}`, 'idempotency-key': 'idem-key-1' },
      payload: { ...payload, items: [{ name: 'Paneer Roll', qty: 3, price: 150 }] },
    });
    expect(conflict.statusCode).toBe(409);
    expect(conflict.json().error.code).toBe('IDEMPOTENCY_CONFLICT');

    const forbiddenRead = await app.inject({
      method: 'GET',
      url: `/api/orders/${r1.json().id}`,
      headers: { authorization: `Bearer ${tokens.otherCustomer}` },
    });
    expect(forbiddenRead.statusCode).toBe(403);

    await app.close();
  });

  it('enforces payment webhook checks, replay rejection, and full state machine', async () => {
    const { app, store, enqueueDispatch, published, tokens } = await setup();

    const created = await app.inject({
      method: 'POST',
      url: '/api/orders',
      headers: { authorization: `Bearer ${tokens.customer}`, 'idempotency-key': 'flow-1' },
      payload: { restaurant_id: restId, items: [{ name: 'Biryani', qty: 1, price: 250 }] },
    });
    expect(created.statusCode).toBe(201);
    const orderId = created.json().id as string;

    // ACCEPTED before payment -> 409 PAYMENT_REQUIRED
    const earlyAccept = await app.inject({
      method: 'POST',
      url: `/api/orders/${orderId}/status`,
      headers: { authorization: `Bearer ${tokens.restaurant}` },
      payload: { status: 'ACCEPTED' },
    });
    expect(earlyAccept.statusCode).toBe(409);
    expect(earlyAccept.json().error.code).toBe('PAYMENT_REQUIRED');

    // Invalid signature -> 401
    const badRaw = JSON.stringify({ id: 'evt_bad', type: 'payment.succeeded', data: { order_id: orderId, amount: 250 } });
    const badSig = await app.inject({
      method: 'POST',
      url: '/api/payments/webhook',
      headers: { 'content-type': 'application/json', 'x-signature': 't=123,v1=' + 'a'.repeat(64) },
      payload: badRaw,
    });
    expect(badSig.statusCode).toBe(401);

    // Amount mismatch -> 400 and rolls back event_id
    const now = Math.floor(Date.now() / 1000);
    const mismatchRaw = JSON.stringify({ id: 'evt_mm', type: 'payment.succeeded', data: { order_id: orderId, amount: 100 } });
    const mismatch = await app.inject({
      method: 'POST',
      url: '/api/payments/webhook',
      headers: { 'content-type': 'application/json', 'x-signature': signWebhookPayload(mismatchRaw, now, webhookSecret) },
      payload: mismatchRaw,
    });
    expect(mismatch.statusCode).toBe(400);
    expect(mismatch.json().error.code).toBe('AMOUNT_MISMATCH');
    expect(store.paymentEvents.has('evt_mm')).toBe(false);

    // Valid webhook -> 200 and sets paid = true
    const okRaw = JSON.stringify({ id: 'evt_ok', type: 'payment.succeeded', data: { order_id: orderId, amount: 250 } });
    const okHook = await app.inject({
      method: 'POST',
      url: '/api/payments/webhook',
      headers: { 'content-type': 'application/json', 'x-signature': signWebhookPayload(okRaw, now, webhookSecret) },
      payload: okRaw,
    });
    expect(okHook.statusCode).toBe(200);
    expect(store.orders.get(orderId)?.paid).toBe(true);

    // Replay -> 409
    const replay = await app.inject({
      method: 'POST',
      url: '/api/payments/webhook',
      headers: { 'content-type': 'application/json', 'x-signature': signWebhookPayload(okRaw, now, webhookSecret) },
      payload: okRaw,
    });
    expect(replay.statusCode).toBe(409);
    expect(replay.json().error.code).toBe('WEBHOOK_REPLAY');

    // ACCEPTED -> READY triggers dispatch enqueue
    const accepted = await app.inject({
      method: 'POST',
      url: `/api/orders/${orderId}/status`,
      headers: { authorization: `Bearer ${tokens.restaurant}` },
      payload: { status: 'ACCEPTED' },
    });
    expect(accepted.statusCode).toBe(200);
    expect(accepted.json().status).toBe('ACCEPTED');

    // Illegal jump ACCEPTED -> DELIVERED
    const jump = await app.inject({
      method: 'POST',
      url: `/api/orders/${orderId}/status`,
      headers: { authorization: `Bearer ${tokens.rider}` },
      payload: { status: 'DELIVERED' },
    });
    expect(jump.statusCode).toBe(403);

    const ready = await app.inject({
      method: 'POST',
      url: `/api/orders/${orderId}/status`,
      headers: { authorization: `Bearer ${tokens.restaurant}` },
      payload: { status: 'READY' },
    });
    expect(ready.statusCode).toBe(200);
    expect(enqueueDispatch).toHaveBeenCalledWith(orderId);

    // Assign rider and complete PICKED_UP -> DELIVERED releasing capacity
    store.orders.get(orderId)!.rider_id = riderId;
    store.riders.get(riderId)!.load = 1;

    const picked = await app.inject({
      method: 'POST',
      url: `/api/orders/${orderId}/status`,
      headers: { authorization: `Bearer ${tokens.rider}` },
      payload: { status: 'PICKED_UP' },
    });
    expect(picked.statusCode).toBe(200);

    const delivered = await app.inject({
      method: 'POST',
      url: `/api/orders/${orderId}/status`,
      headers: { authorization: `Bearer ${tokens.rider}` },
      payload: { status: 'DELIVERED' },
    });
    expect(delivered.statusCode).toBe(200);
    expect(store.riders.get(riderId)!.load).toBe(0);
    expect(published.length).toBeGreaterThanOrEqual(4);

    await app.close();
  });

  it('enforces cancellation rules and releases live offer capacity once', async () => {
    const { app, store, tokens } = await setup();

    const created = await app.inject({
      method: 'POST',
      url: '/api/orders',
      headers: { authorization: `Bearer ${tokens.customer}`, 'idempotency-key': 'cancel-1' },
      payload: { restaurant_id: restId, items: [{ name: 'Dosa', qty: 1, price: 120 }] },
    });
    const orderId = created.json().id as string;

    // Move to READY with a pending offer holding rider capacity = 1
    const order = store.orders.get(orderId)!;
    order.paid = true;
    order.status = 'READY';
    store.offers.set('66666666-6666-6666-6666-666666666666', {
      id: '66666666-6666-6666-6666-666666666666',
      order_id: orderId,
      rider_id: riderId,
      status: 'pending',
    });
    store.riders.get(riderId)!.load = 1;

    // Customer cannot cancel after PLACED
    const custCancel = await app.inject({
      method: 'POST',
      url: `/api/orders/${orderId}/status`,
      headers: { authorization: `Bearer ${tokens.customer}` },
      payload: { status: 'CANCELLED' },
    });
    expect(custCancel.statusCode).toBe(409);

    // Admin can cancel READY order -> cancels offer and frees rider load
    const adminCancel = await app.inject({
      method: 'POST',
      url: `/api/orders/${orderId}/status`,
      headers: { authorization: `Bearer ${tokens.admin}` },
      payload: { status: 'CANCELLED' },
    });
    expect(adminCancel.statusCode).toBe(200);
    expect(store.offers.get('66666666-6666-6666-6666-666666666666')?.status).toBe('cancelled');
    expect(store.riders.get(riderId)!.load).toBe(0);

    await app.close();
  });
});
