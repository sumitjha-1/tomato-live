import { EventEmitter } from 'node:events';
import { describe, expect, it, vi } from 'vitest';
import { signToken } from '../src/auth.js';
import { loadConfig } from '../src/config.js';
import type { Db } from '../src/db.js';
import { computeEtaMinutes, haversineKm } from '../src/geo.js';
import type { OrderRow } from '../src/modules/orders.js';
import { buildTemplateAnswer, classifyDelayReason } from '../src/modules/support.js';
import type { RedisBundle } from '../src/redis.js';
import { buildApp } from '../src/server.js';

function makeMockSub() {
  class FakeSub extends EventEmitter {
    connect = vi.fn(async () => {});
    subscribe = vi.fn(async () => 1);
    unsubscribe = vi.fn(async () => 1);
    quit = vi.fn(async () => 'OK');
  }
  return new FakeSub();
}

describe('Phases 4 & 5: ETA, SSE live tracking, grounded AI support', () => {
  const jwtSecret = 'test_secret_key_for_phase_4_5_tests';
  const custId = '11111111-1111-1111-1111-111111111111';
  const otherId = '22222222-2222-2222-2222-222222222222';
  const restId = '33333333-3333-3333-3333-333333333333';
  const riderId = '44444444-4444-4444-4444-444444444444';
  const orderId = '55555555-5555-5555-5555-555555555555';

  const sampleOrder = (overrides: Partial<OrderRow> = {}): OrderRow => ({
    id: orderId,
    customer_id: custId,
    restaurant_id: restId,
    rider_id: riderId,
    status: 'READY',
    items: [{ name: 'Thali', qty: 1, price: 200 }],
    total: 200,
    paid: true,
    idempotency_key: 'k-track',
    request_hash: 'h-track',
    delivery_lat: 28.63,
    delivery_lng: 77.23,
    restaurant_lat: 28.61,
    restaurant_lng: 77.21,
    dispatch_round: 1,
    accepted_at: new Date(Date.now() - 20 * 60_000).toISOString(),
    ready_at: new Date(Date.now() - 2 * 60_000).toISOString(),
    picked_up_at: null,
    delivered_at: null,
    cancelled_at: null,
    created_at: new Date(Date.now() - 25 * 60_000).toISOString(),
    updated_at: new Date().toISOString(),
    ...overrides,
  });

  it('computes haversine distance and ETA before/after PICKED_UP and delivered', () => {
    const rest = { lat: 28.61, lng: 77.21 };
    const cust = { lat: 28.63, lng: 77.23 };
    // Non-collinear rider position so rider -> rest -> cust is strictly longer than rider -> cust.
    const rider = { lat: 28.6, lng: 77.23 };

    expect(haversineKm(rest, rest)).toBe(0);
    const beforePickup = computeEtaMinutes('READY', rider, rest, cust)!;
    const afterPickup = computeEtaMinutes('PICKED_UP', rider, rest, cust)!;
    expect(beforePickup.distance_km).toBeGreaterThan(0);
    expect(afterPickup.distance_km).toBeLessThan(beforePickup.distance_km);
    expect(computeEtaMinutes('READY', null, rest, cust)!.distance_km).toBeGreaterThan(0);
    expect(computeEtaMinutes('DELIVERED', rider, rest, cust)).toEqual({ distance_km: 0, eta_minutes: 0 });
  });

  it('classifies all 5 AI support delay reasons accurately', () => {
    expect(
      classifyDelayReason({ status: 'PLACED', paid: false, rider_id: null, eta_minutes: null, elapsed_minutes: 2, accepted_elapsed_minutes: null }),
    ).toBe('PAYMENT_PENDING');
    expect(
      classifyDelayReason({ status: 'ACCEPTED', paid: true, rider_id: null, eta_minutes: 10, elapsed_minutes: 20, accepted_elapsed_minutes: 18 }),
    ).toBe('RESTAURANT_SLOW');
    expect(
      classifyDelayReason({ status: 'READY', paid: true, rider_id: null, eta_minutes: 12, elapsed_minutes: 12, accepted_elapsed_minutes: 10 }),
    ).toBe('NO_RIDER_AVAILABLE');
    expect(
      classifyDelayReason({ status: 'PICKED_UP', paid: true, rider_id: riderId, eta_minutes: 32, elapsed_minutes: 15, accepted_elapsed_minutes: 10 }),
    ).toBe('RIDER_FAR');
    expect(
      classifyDelayReason({ status: 'PICKED_UP', paid: true, rider_id: riderId, eta_minutes: 8, elapsed_minutes: 15, accepted_elapsed_minutes: 10 }),
    ).toBe('NOT_DELAYED');
    expect(
      classifyDelayReason({ status: 'DELIVERED', paid: true, rider_id: riderId, eta_minutes: 0, elapsed_minutes: 50, accepted_elapsed_minutes: 45 }),
    ).toBe('NOT_DELAYED');

    const msg = buildTemplateAnswer({
      order_id: orderId,
      status: 'READY',
      paid: true,
      total: 200,
      rider_id: null,
      eta_minutes: 10,
      distance_km: 2,
      elapsed_minutes: 10,
      delay_reason: 'NO_RIDER_AVAILABLE',
    });
    expect(msg).toContain('NO_RIDER_AVAILABLE');
  });

  it('returns grounded template response from POST /api/support/ask and enforces ownership', async () => {
    const order = sampleOrder({ rider_id: null, status: 'READY' });
    const db: Db = {
      pool: {} as Db['pool'],
      query: vi.fn(async () => ({ rows: [order], rowCount: 1 })) as unknown as Db['query'],
      withTx: vi.fn() as unknown as Db['withTx'],
      runSchema: vi.fn(async () => {}),
      close: vi.fn(async () => {}),
    };
    const redis: RedisBundle = {
      client: { geopos: vi.fn(async () => [[null, null]]) } as unknown as RedisBundle['client'],
      subscriber: { duplicate: makeMockSub } as unknown as RedisBundle['subscriber'],
      connectionOptions: { url: 'redis://localhost:6379', maxRetriesPerRequest: null },
      close: vi.fn(async () => {}),
    };
    const config = loadConfig({ NODE_ENV: 'test', JWT_SECRET: jwtSecret, OPENAI_API_KEY: '' });
    const app = await buildApp({ config, db, redis, enableWorker: false, enableSweeper: false });

    const custToken = signToken({ id: custId, role: 'customer' }, jwtSecret);
    const otherToken = signToken({ id: otherId, role: 'customer' }, jwtSecret);

    const denied = await app.inject({
      method: 'POST',
      url: '/api/support/ask',
      headers: { authorization: `Bearer ${otherToken}` },
      payload: { order_id: orderId, question: 'Where is my food?' },
    });
    expect(denied.statusCode).toBe(403);

    const ok = await app.inject({
      method: 'POST',
      url: '/api/support/ask',
      headers: { authorization: `Bearer ${custToken}` },
      payload: { order_id: orderId, question: 'Why is my order delayed?' },
    });
    expect(ok.statusCode).toBe(200);
    const body = ok.json();
    expect(body.source).toBe('template');
    expect(body.delay_reason).toBe('NO_RIDER_AVAILABLE');
    expect(body.facts.order_id).toBe(orderId);
    expect(body.answer).toContain('READY');

    await app.close();
  });

  it('enforces SSE tracking ownership and streams snapshot over ?token=', async () => {
    const order = sampleOrder();
    const db: Db = {
      pool: {} as Db['pool'],
      query: vi.fn(async () => ({ rows: [order], rowCount: 1 })) as unknown as Db['query'],
      withTx: vi.fn() as unknown as Db['withTx'],
      runSchema: vi.fn(async () => {}),
      close: vi.fn(async () => {}),
    };
    const fakeSub = makeMockSub();
    const redis: RedisBundle = {
      client: { geopos: vi.fn(async () => [['77.210', '28.615']]) } as unknown as RedisBundle['client'],
      subscriber: { duplicate: () => fakeSub } as unknown as RedisBundle['subscriber'],
      connectionOptions: { url: 'redis://localhost:6379', maxRetriesPerRequest: null },
      close: vi.fn(async () => {}),
    };
    const config = loadConfig({ NODE_ENV: 'test', JWT_SECRET: jwtSecret });
    const app = await buildApp({ config, db, redis, enableWorker: false, enableSweeper: false });

    const custToken = signToken({ id: custId, role: 'customer' }, jwtSecret);
    const otherToken = signToken({ id: otherId, role: 'customer' }, jwtSecret);

    const denied = await app.inject({
      method: 'GET',
      url: `/api/orders/${orderId}/track?token=${otherToken}`,
    });
    expect(denied.statusCode).toBe(403);

    // Listen on an ephemeral port so SSE streaming can be asserted and closed cleanly.
    const addr = await app.listen({ port: 0, host: '127.0.0.1' });
    const controller = new AbortController();
    const resp = await fetch(`${addr}/api/orders/${orderId}/track?token=${custToken}`, {
      signal: controller.signal,
    });
    expect(resp.status).toBe(200);
    expect(resp.headers.get('content-type')).toContain('text/event-stream');

    const reader = resp.body!.getReader();
    const chunk1 = await reader.read();
    const text1 = new TextDecoder().decode(chunk1.value);
    expect(text1).toContain('event: snapshot');
    expect(text1).toContain(orderId);
    expect(text1).toContain('eta_minutes');

    controller.abort();
    await reader.cancel().catch(() => {});
    await app.close();
  });
});
