import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { loadConfig } from '../src/config.js';
import { type Db, createDb } from '../src/db.js';
import { createDispatchService } from '../src/modules/dispatch.js';
import { signWebhookPayload } from '../src/modules/payments.js';
import { type RedisBundle, createRedis } from '../src/redis.js';
import { buildApp } from '../src/server.js';

const shouldRun =
  process.env.RUN_INTEGRATION === 'true' && Boolean(process.env.DATABASE_URL) && Boolean(process.env.REDIS_URL);

describe.skipIf(!shouldRun)('Integration (real Postgres + Redis)', () => {
  let db: Db;
  let redis: RedisBundle;
  let app: Awaited<ReturnType<typeof buildApp>>;
  let webhookSecret: string;

  beforeAll(async () => {
    const config = loadConfig({
      ...process.env,
      NODE_ENV: 'test',
      EVAL_MODE: 'true',
    });
    webhookSecret = config.WEBHOOK_SECRET;
    db = createDb(config.DATABASE_URL);
    redis = createRedis(config.REDIS_URL);
    await db.runSchema();
    await redis.client.connect();
    app = await buildApp({ config, db, redis, enableWorker: false, enableSweeper: false });
  }, 30_000);

  afterAll(async () => {
    await app?.close();
    await redis?.close();
    await db?.close();
  }, 15_000);

  it('prevents double assignment, respects capacity, and handles parallel idempotency + webhook replay', async () => {
    const actorsRes = await app.inject({
      method: 'POST',
      url: '/api/eval/actors',
      payload: {
        riders: 2,
        restaurants: 1,
        customers: 1,
        near: { lat: 28.6139, lng: 77.209 },
        rider_capacity: 1,
      },
    });
    expect(actorsRes.statusCode).toBe(200);
    const { riders, restaurants, customers } = actorsRes.json();

    for (const r of riders) {
      await app.inject({
        method: 'POST',
        url: `/api/riders/${r.id}/location`,
        headers: { authorization: `Bearer ${r.token}` },
        payload: { lat: 28.6139, lng: 77.209 },
      });
    }

    const orderPayload = {
      restaurant_id: restaurants[0].id,
      items: [{ name: 'Masala Dosa', qty: 1, price: 180 }],
    };

    const idemKey = `int-${Date.now()}`;
    const [o1, o2] = await Promise.all([
      app.inject({
        method: 'POST',
        url: '/api/orders',
        headers: { authorization: `Bearer ${customers[0].token}`, 'idempotency-key': idemKey },
        payload: orderPayload,
      }),
      app.inject({
        method: 'POST',
        url: '/api/orders',
        headers: { authorization: `Bearer ${customers[0].token}`, 'idempotency-key': idemKey },
        payload: orderPayload,
      }),
    ]);
    const orderId = o1.json().id;
    expect(o1.json().id).toBe(o2.json().id);

    const raw = JSON.stringify({
      id: `evt_int_${Date.now()}`,
      type: 'payment.succeeded',
      data: { order_id: orderId, amount: 180 },
    });
    const ts = Math.floor(Date.now() / 1000);
    const sig = signWebhookPayload(raw, ts, webhookSecret);
    const [w1, w2] = await Promise.all([
      app.inject({ method: 'POST', url: '/api/payments/webhook', headers: { 'content-type': 'application/json', 'x-signature': sig }, payload: raw }),
      app.inject({ method: 'POST', url: '/api/payments/webhook', headers: { 'content-type': 'application/json', 'x-signature': sig }, payload: raw }),
    ]);
    expect(new Set([w1.statusCode, w2.statusCode])).toEqual(new Set([200, 409]));

    await app.inject({
      method: 'POST',
      url: `/api/orders/${orderId}/status`,
      headers: { authorization: `Bearer ${restaurants[0].token}` },
      payload: { status: 'ACCEPTED' },
    });
    await app.inject({
      method: 'POST',
      url: `/api/orders/${orderId}/status`,
      headers: { authorization: `Bearer ${restaurants[0].token}` },
      payload: { status: 'READY' },
    });

    const svc = createDispatchService({
      config: loadConfig({ ...process.env, NODE_ENV: 'test', EVAL_MODE: 'true' }),
      db,
      redis,
      enableWorker: false,
      enableSweeper: false,
    });
    await Promise.all([svc.dispatchOrder(orderId), svc.dispatchOrder(orderId), svc.dispatchOrder(orderId)]);

    const liveOffers = await db.query<{ cnt: string }>(
      `SELECT COUNT(*)::text AS cnt FROM offers WHERE order_id = $1 AND status IN ('pending','accepted')`,
      [orderId],
    );
    expect(Number(liveOffers.rows[0].cnt)).toBe(1);
    await svc.close();
  }, 30_000);
});
