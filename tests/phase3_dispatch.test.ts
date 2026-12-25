import crypto from 'node:crypto';
import { describe, expect, it, vi } from 'vitest';
import { signToken } from '../src/auth.js';
import { loadConfig } from '../src/config.js';
import type { Db } from '../src/db.js';
import { createDispatchService } from '../src/modules/dispatch.js';
import type { OrderRow } from '../src/modules/orders.js';
import { createUserRateLimiter } from '../src/modules/rateLimit.js';
import { pruneOfflineRiders } from '../src/modules/riders.js';
import type { RedisBundle } from '../src/redis.js';
import { buildApp } from '../src/server.js';

interface SimOffer {
  id: string;
  order_id: string;
  rider_id: string;
  round: number;
  status: 'pending' | 'accepted' | 'expired' | 'cancelled';
  expires_at: number;
}

function makeFakeRedis() {
  const geo = new Map<string, { lat: number; lng: number }>();
  const seen = new Map<string, number>();
  const activeByRider = new Map<string, Set<string>>();
  const meta = new Map<string, string>();
  const counters = new Map<string, number>();
  const published: Array<{ channel: string; payload: string }> = [];

  const client = {
    pipeline: () => {
      const results: Array<[Error | null, unknown]> = [];
      const pipe = {
        geoadd: (_k: string, lng: number, lat: number, member: string) => {
          geo.set(member, { lat, lng });
          results.push([null, 1]);
          return pipe;
        },
        zadd: (_k: string, score: number, member: string) => {
          seen.set(member, score);
          results.push([null, 1]);
          return pipe;
        },
        zrem: (k: string, ...members: string[]) => {
          for (const m of members) {
            if (k === 'riders:geo') geo.delete(m);
            if (k === 'riders:last_seen') seen.delete(m);
          }
          results.push([null, members.length]);
          return pipe;
        },
        smembers: (k: string) => {
          const rid = k.split(':active:')[1];
          results.push([null, [...(activeByRider.get(rid) ?? [])]]);
          return pipe;
        },
        sadd: (k: string, val: string) => {
          const rid = k.split(':active:')[1];
          if (!activeByRider.has(rid)) activeByRider.set(rid, new Set());
          activeByRider.get(rid)!.add(val);
          results.push([null, 1]);
          return pipe;
        },
        srem: (k: string, val: string) => {
          const rid = k.split(':active:')[1];
          activeByRider.get(rid)?.delete(val);
          results.push([null, 1]);
          return pipe;
        },
        set: (k: string, v: string) => {
          meta.set(k, v);
          results.push([null, 'OK']);
          return pipe;
        },
        del: (k: string) => {
          meta.delete(k);
          results.push([null, 1]);
          return pipe;
        },
        publish: (ch: string, payload: string) => {
          published.push({ channel: ch, payload });
          results.push([null, 1]);
          return pipe;
        },
        incr: (k: string) => {
          const next = (counters.get(k) ?? 0) + 1;
          counters.set(k, next);
          results.push([null, next]);
          return pipe;
        },
        expire: () => {
          results.push([null, 1]);
          return pipe;
        },
        exec: async () => results,
      };
      return pipe;
    },
    mget: vi.fn(async (keys: string[]) => keys.map((k) => meta.get(k) ?? null)),
    publish: vi.fn(async (ch: string, payload: string) => {
      published.push({ channel: ch, payload });
      return 1;
    }),
    zrangebyscore: vi.fn(async (_k: string, _min: string, max: number) =>
      [...seen.entries()].filter(([, score]) => score <= max).map(([id]) => id),
    ),
    zmscore: vi.fn(async (_k: string, ...members: string[]) =>
      members.map((m) => (seen.has(m) ? String(seen.get(m)) : null)),
    ),
    geosearch: vi.fn(async (_k: string, _from: string, lng: number, lat: number, _by: string, radiusKm: number) => {
      const list = [...geo.entries()]
        .map(([id, p]) => {
          const d = Math.hypot((p.lat - lat) * 111, (p.lng - lng) * 111);
          return [id, d.toFixed(3)] as [string, string];
        })
        .filter(([, d]) => Number(d) <= radiusKm)
        .sort((a, b) => Number(a[1]) - Number(b[1]));
      return list;
    }),
  };

  const redis: RedisBundle = {
    client: client as unknown as RedisBundle['client'],
    subscriber: {} as RedisBundle['subscriber'],
    connectionOptions: { url: 'redis://localhost:6379', maxRetriesPerRequest: null },
    close: vi.fn(async () => {}),
  };

  return { redis, geo, seen, meta, published };
}

function makeFakeDispatchDb() {
  const orders = new Map<string, OrderRow>();
  const riders = new Map<string, { id: string; load: number; capacity: number }>();
  const offers = new Map<string, SimOffer>();

  const query = vi.fn(async (sql: string, params: unknown[] = []) => {
    const s = sql.replace(/\s+/g, ' ').trim();

    if (s.startsWith('SELECT * FROM orders WHERE id = $1')) {
      const o = orders.get(String(params[0]));
      return o ? { rows: [o], rowCount: 1 } : { rows: [], rowCount: 0 };
    }
    if (s.startsWith('SELECT status, rider_id, dispatch_round FROM orders WHERE id = $1 FOR UPDATE')) {
      const o = orders.get(String(params[0]));
      return o ? { rows: [{ status: o.status, rider_id: o.rider_id, dispatch_round: o.dispatch_round }], rowCount: 1 } : { rows: [], rowCount: 0 };
    }
    if (s.startsWith("SELECT id FROM offers WHERE order_id = $1 AND status IN ('pending', 'accepted')")) {
      const live = [...offers.values()].find(
        (f) => f.order_id === params[0] && (f.status === 'pending' || f.status === 'accepted'),
      );
      return live ? { rows: [{ id: live.id }], rowCount: 1 } : { rows: [], rowCount: 0 };
    }
    if (s.startsWith('SELECT COUNT(*)::text AS cnt FROM orders')) {
      const cnt = [...orders.values()].filter((o) => o.status === 'READY' && !o.rider_id).length;
      return { rows: [{ cnt: String(cnt) }], rowCount: 1 };
    }
    if (s.startsWith('SELECT rider_id FROM offers WHERE order_id = $1 AND round = $2')) {
      const tried = [...offers.values()].filter((f) => f.order_id === params[0] && f.round === params[1]);
      return { rows: tried.map((f) => ({ rider_id: f.rider_id })), rowCount: tried.length };
    }
    if (s.startsWith('UPDATE riders SET load = load + 1 WHERE id = $1 AND load < capacity')) {
      const r = riders.get(String(params[0]));
      if (!r || r.load >= r.capacity) return { rows: [], rowCount: 0 };
      r.load += 1;
      return { rows: [{ ...r }], rowCount: 1 };
    }
    if (s.startsWith('INSERT INTO offers (')) {
      const [orderId, riderId, round, ttlSec] = params;
      // Enforce partial unique index: only one live offer per order.
      const dup = [...offers.values()].find(
        (f) => f.order_id === orderId && (f.status === 'pending' || f.status === 'accepted'),
      );
      if (dup) {
        const err = new Error('duplicate live offer') as Error & { code?: string };
        err.code = '23505';
        throw err;
      }
      const offer: SimOffer = {
        id: crypto.randomUUID(),
        order_id: String(orderId),
        rider_id: String(riderId),
        round: Number(round),
        status: 'pending',
        expires_at: Date.now() + Number(ttlSec) * 1000,
      };
      offers.set(offer.id, offer);
      return { rows: [{ ...offer, expires_at: new Date(offer.expires_at).toISOString() }], rowCount: 1 };
    }
    if (s.startsWith('UPDATE orders SET dispatch_round = dispatch_round + 1')) {
      const o = orders.get(String(params[0]));
      if (!o || o.status !== 'READY' || o.rider_id) return { rows: [], rowCount: 0 };
      o.dispatch_round += 1;
      return { rows: [o], rowCount: 1 };
    }
    if (s.startsWith("UPDATE offers SET status = 'expired'")) {
      const f = offers.get(String(params[0]));
      if (!f || f.status !== 'pending' || f.expires_at > Date.now()) return { rows: [], rowCount: 0 };
      f.status = 'expired';
      return { rows: [{ order_id: f.order_id, rider_id: f.rider_id }], rowCount: 1 };
    }
    if (s.startsWith('UPDATE riders SET load = GREATEST(load - 1, 0)')) {
      const r = riders.get(String(params[0]));
      if (r) r.load = Math.max(0, r.load - 1);
      return { rows: [], rowCount: r ? 1 : 0 };
    }
    if (s.startsWith("SELECT id FROM offers WHERE status = 'pending' AND expires_at <= now()")) {
      const rows = [...offers.values()].filter((f) => f.status === 'pending' && f.expires_at <= Date.now()).map((f) => ({ id: f.id }));
      return { rows, rowCount: rows.length };
    }
    if (s.startsWith('SELECT o.id FROM orders o WHERE o.status')) {
      const rows = [...orders.values()]
        .filter((o) => o.status === 'READY' && !o.rider_id && ![...offers.values()].some((f) => f.order_id === o.id && (f.status === 'pending' || f.status === 'accepted')))
        .map((o) => ({ id: o.id }));
      return { rows, rowCount: rows.length };
    }
    if (s.startsWith('SELECT id AS offer_id, order_id FROM offers')) {
      const rows = [...offers.values()]
        .filter((f) => f.rider_id === params[0] && f.status === 'pending' && f.expires_at > Date.now())
        .map((f) => ({ offer_id: f.id, order_id: f.order_id }));
      return { rows, rowCount: rows.length };
    }
    if (s.startsWith("UPDATE offers SET status = 'accepted'")) {
      const f = offers.get(String(params[0]));
      if (!f || f.rider_id !== params[1] || f.status !== 'pending' || f.expires_at <= Date.now()) {
        return { rows: [], rowCount: 0 };
      }
      f.status = 'accepted';
      return { rows: [{ ...f, expires_at: new Date(f.expires_at).toISOString() }], rowCount: 1 };
    }
    if (s.startsWith('UPDATE orders SET rider_id = $2')) {
      const o = orders.get(String(params[0]));
      if (!o || o.status !== 'READY') return { rows: [], rowCount: 0 };
      o.rider_id = String(params[1]);
      return { rows: [o], rowCount: 1 };
    }
    if (s.startsWith('SELECT * FROM offers WHERE id = $1')) {
      const f = offers.get(String(params[0]));
      return f ? { rows: [{ ...f, expires_at: new Date(f.expires_at).toISOString() }], rowCount: 1 } : { rows: [], rowCount: 0 };
    }
    if (s.startsWith('INSERT INTO order_events')) {
      return { rows: [], rowCount: 1 };
    }
    throw new Error(`Unhandled SQL in phase3 mock: ${s}`);
  });

  const withTx = vi.fn(async (fn: (client: { query: typeof query }) => Promise<unknown>) => {
    const snapOrders = new Map([...orders.entries()].map(([k, v]) => [k, { ...v }]));
    const snapRiders = new Map([...riders.entries()].map(([k, v]) => [k, { ...v }]));
    const snapOffers = new Map([...offers.entries()].map(([k, v]) => [k, { ...v }]));
    try {
      return await fn({ query });
    } catch (err) {
      orders.clear();
      snapOrders.forEach((v, k) => orders.set(k, v));
      riders.clear();
      snapRiders.forEach((v, k) => riders.set(k, v));
      offers.clear();
      snapOffers.forEach((v, k) => offers.set(k, v));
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

  return { db, orders, riders, offers };
}

describe('Phase 3: Redis GEO pings, dispatch fairness, races, sweeper, rate limit', () => {
  const jwtSecret = 'test_secret_key_for_phase_3_tests';
  const rNear = '10000000-0000-0000-0000-000000000001';
  const rFar = '10000000-0000-0000-0000-000000000002';
  const orderId = '20000000-0000-0000-0000-000000000001';

  const makeOrder = (): OrderRow => ({
    id: orderId,
    customer_id: '30000000-0000-0000-0000-000000000001',
    restaurant_id: '40000000-0000-0000-0000-000000000001',
    rider_id: null,
    status: 'READY',
    items: [{ name: 'Roll', qty: 1, price: 100 }],
    total: 100,
    paid: true,
    idempotency_key: 'k1',
    request_hash: 'h1',
    delivery_lat: 28.62,
    delivery_lng: 77.22,
    restaurant_lat: 28.61,
    restaurant_lng: 77.21,
    dispatch_round: 1,
    accepted_at: null,
    ready_at: new Date().toISOString(),
    picked_up_at: null,
    delivered_at: null,
    cancelled_at: null,
    created_at: new Date().toISOString(),
    updated_at: new Date().toISOString(),
  });

  it('ingests GPS pings into Redis GEO with zero Postgres writes and prunes offline riders', async () => {
    const config = loadConfig({ NODE_ENV: 'test', JWT_SECRET: jwtSecret });
    const { db } = makeFakeDispatchDb();
    const { redis, geo, seen } = makeFakeRedis();
    const app = await buildApp({ config, db, redis, enableWorker: false, enableSweeper: false });

    const token = signToken({ id: rNear, role: 'rider' }, jwtSecret);
    const res = await app.inject({
      method: 'POST',
      url: `/api/riders/${rNear}/location`,
      headers: { authorization: `Bearer ${token}` },
      payload: { lat: 28.6105, lng: 77.2105 },
    });
    expect(res.statusCode).toBe(200);
    expect(geo.has(rNear)).toBe(true);
    expect(db.query).not.toHaveBeenCalled();

    // Mark stale and prune
    seen.set(rNear, Date.now() - 120_000);
    const pruned = await pruneOfflineRiders(redis, 60);
    expect(pruned).toBe(1);
    expect(geo.has(rNear)).toBe(false);

    await app.close();
  });

  it('dispatches nearest rider, skips tried riders after expiry, bumps round when exhausted', async () => {
    const config = loadConfig({ NODE_ENV: 'test', JWT_SECRET: jwtSecret, OFFER_TTL_SECONDS: '1' });
    const { db, orders, riders, offers } = makeFakeDispatchDb();
    const { redis, geo, seen } = makeFakeRedis();
    orders.set(orderId, makeOrder());
    riders.set(rNear, { id: rNear, load: 0, capacity: 1 });
    riders.set(rFar, { id: rFar, load: 0, capacity: 1 });
    geo.set(rNear, { lat: 28.6102, lng: 77.2102 });
    geo.set(rFar, { lat: 28.615, lng: 77.215 });
    seen.set(rNear, Date.now());
    seen.set(rFar, Date.now());

    const svc = createDispatchService({ config, db, redis, enableWorker: false, enableSweeper: false });

    // First offer goes to nearest rider (rNear)
    const d1 = await svc.dispatchOrder(orderId);
    expect(d1.offered).toBe(true);
    expect(d1.riderId).toBe(rNear);
    expect(riders.get(rNear)!.load).toBe(1);

    // Force expire -> releases capacity once
    const firstOffer = offers.get(d1.offerId!)!;
    firstOffer.expires_at = Date.now() - 500;
    expect((await svc.expireOffer(firstOffer.id)).expired).toBe(true);
    expect((await svc.expireOffer(firstOffer.id)).expired).toBe(false);
    expect(riders.get(rNear)!.load).toBe(0);

    // Next offer skips rNear (already tried in round 1) and picks rFar
    const d2 = await svc.dispatchOrder(orderId);
    expect(d2.offered).toBe(true);
    expect(d2.riderId).toBe(rFar);

    // Expire rFar too -> next dispatch bumps round from 1 to 2
    const secondOffer = offers.get(d2.offerId!)!;
    secondOffer.expires_at = Date.now() - 500;
    await svc.expireOffer(secondOffer.id);

    const d3 = await svc.dispatchOrder(orderId);
    expect(d3.offered).toBe(false);
    expect(orders.get(orderId)!.dispatch_round).toBe(2);

    await svc.close();
  });

  it('serves exact GET /offers shape, idempotent accept, and rejects expired accept with 409', async () => {
    const config = loadConfig({ NODE_ENV: 'test', JWT_SECRET: jwtSecret });
    const { db, orders, riders, offers } = makeFakeDispatchDb();
    const { redis, meta } = makeFakeRedis();
    orders.set(orderId, makeOrder());
    riders.set(rNear, { id: rNear, load: 1, capacity: 2 });
    const offerId = '50000000-0000-0000-0000-000000000001';
    offers.set(offerId, {
      id: offerId,
      order_id: orderId,
      rider_id: rNear,
      round: 1,
      status: 'pending',
      expires_at: Date.now() + 30_000,
    });

    const app = await buildApp({ config, db, redis, enableWorker: false, enableSweeper: false });
    const riderToken = signToken({ id: rNear, role: 'rider' }, jwtSecret);

    const list = await app.inject({
      method: 'GET',
      url: `/api/riders/${rNear}/offers`,
      headers: { authorization: `Bearer ${riderToken}` },
    });
    expect(list.statusCode).toBe(200);
    expect(list.json()).toEqual({ offers: [{ offer_id: offerId, order_id: orderId }] });

    const a1 = await app.inject({
      method: 'POST',
      url: `/api/riders/${rNear}/offers/${offerId}/accept`,
      headers: { authorization: `Bearer ${riderToken}` },
    });
    expect(a1.statusCode).toBe(200);
    expect(a1.json().order.rider_id).toBe(rNear);
    expect(meta.has(`order:track_meta:${orderId}`)).toBe(true);

    // Repeat accept by same rider returns 200 idempotently
    const a2 = await app.inject({
      method: 'POST',
      url: `/api/riders/${rNear}/offers/${offerId}/accept`,
      headers: { authorization: `Bearer ${riderToken}` },
    });
    expect(a2.statusCode).toBe(200);

    // Expired offer returns 409 OFFER_EXPIRED
    const expiredId = '50000000-0000-0000-0000-000000000002';
    offers.set(expiredId, {
      id: expiredId,
      order_id: orderId,
      rider_id: rNear,
      round: 1,
      status: 'expired',
      expires_at: Date.now() - 1000,
    });
    const late = await app.inject({
      method: 'POST',
      url: `/api/riders/${rNear}/offers/${expiredId}/accept`,
      headers: { authorization: `Bearer ${riderToken}` },
    });
    expect(late.statusCode).toBe(409);
    expect(late.json().error.code).toBe('OFFER_EXPIRED');

    await app.close();
  });

  it('sweeps offline riders, overdue offers, and stuck READY orders', async () => {
    const config = loadConfig({ NODE_ENV: 'test', JWT_SECRET: jwtSecret });
    const { db, orders, riders, offers } = makeFakeDispatchDb();
    const { redis, geo, seen } = makeFakeRedis();

    orders.set(orderId, makeOrder());
    riders.set(rNear, { id: rNear, load: 1, capacity: 2 });
    geo.set(rNear, { lat: 28.61, lng: 77.21 });
    seen.set(rNear, Date.now() - 120_000);
    offers.set('60000000-0000-0000-0000-000000000001', {
      id: '60000000-0000-0000-0000-000000000001',
      order_id: orderId,
      rider_id: rNear,
      round: 1,
      status: 'pending',
      expires_at: Date.now() - 1000,
    });

    const svc = createDispatchService({ config, db, redis, enableWorker: false, enableSweeper: false });
    const stats = await svc.sweepOnce();
    expect(stats.prunedRiders).toBe(1);
    expect(stats.expiredOffers).toBe(1);
    expect(stats.requeuedOrders).toBe(1);
    expect(riders.get(rNear)!.load).toBe(0);
    await svc.close();
  });

  it('rate-limits per user (not per IP)', async () => {
    const { redis } = makeFakeRedis();
    const limiter = createUserRateLimiter(redis, 2);
    const makeReply = () => ({ header: vi.fn() });

    const reqA = { actor: { id: 'u-a', role: 'customer' as const } };
    const reqB = { actor: { id: 'u-b', role: 'customer' as const } };

    await limiter(reqA as never, makeReply() as never);
    await limiter(reqA as never, makeReply() as never);
    await expect(limiter(reqA as never, makeReply() as never)).rejects.toMatchObject({ statusCode: 429, code: 'RATE_LIMITED' });
    // User B is unaffected even from the same IP.
    await expect(limiter(reqB as never, makeReply() as never)).resolves.toBeUndefined();
  });
});
