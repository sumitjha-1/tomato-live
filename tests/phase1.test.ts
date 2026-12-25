import { describe, expect, it, vi } from 'vitest';
import { signToken, verifyToken } from '../src/auth.js';
import { loadConfig } from '../src/config.js';
import type { Db } from '../src/db.js';
import type { RedisBundle } from '../src/redis.js';
import { buildApp } from '../src/server.js';

function makeMockDb(): { db: Db; queries: Array<{ text: string; params: unknown[] | undefined }> } {
  const queries: Array<{ text: string; params: unknown[] | undefined }> = [];
  const fakeClient = {
    query: vi.fn(async (text: string, params?: unknown[]) => {
      queries.push({ text, params });
      return { rows: [], rowCount: 1 };
    }),
  };

  const db = {
    pool: {} as Db['pool'],
    query: fakeClient.query as Db['query'],
    withTx: vi.fn(async (fn: (client: typeof fakeClient) => Promise<unknown>) => fn(fakeClient)) as Db['withTx'],
    runSchema: vi.fn(async () => {}),
    close: vi.fn(async () => {}),
  };

  return { db, queries };
}

function makeMockRedis(): RedisBundle {
  return {
    client: {} as RedisBundle['client'],
    subscriber: {} as RedisBundle['subscriber'],
    connectionOptions: { url: 'redis://localhost:6379', maxRetriesPerRequest: null },
    close: vi.fn(async () => {}),
  };
}

describe('Phase 1: skeleton, auth, errors, OpenAPI, eval hook', () => {
  const secret = 'test_secret_key_for_phase_1_tests';

  it('signs and verifies JWT tokens with role', () => {
    const token = signToken({ id: '11111111-1111-1111-1111-111111111111', role: 'rider' }, secret);
    expect(verifyToken(token, secret)).toEqual({
      id: '11111111-1111-1111-1111-111111111111',
      role: 'rider',
    });
  });

  it('serves /health and OpenAPI /docs/json', async () => {
    const config = loadConfig({ NODE_ENV: 'test', JWT_SECRET: secret, EVAL_MODE: 'true' });
    const { db } = makeMockDb();
    const app = await buildApp({ config, db, redis: makeMockRedis() });

    const health = await app.inject({ method: 'GET', url: '/health' });
    expect(health.statusCode).toBe(200);
    expect(health.json()).toEqual({ status: 'ok', eval_mode: true });

    const docs = await app.inject({ method: 'GET', url: '/docs/json' });
    expect(docs.statusCode).toBe(200);
    expect(docs.json().openapi).toBe('3.0.3');
    expect(docs.json().paths['/api/eval/actors']).toBeDefined();

    await app.close();
  });

  it('enforces single error format on 401 and 404', async () => {
    const config = loadConfig({ NODE_ENV: 'test', JWT_SECRET: secret, EVAL_MODE: 'false' });
    const { db } = makeMockDb();
    const app = await buildApp({ config, db, redis: makeMockRedis() });

    const unauth = await app.inject({ method: 'GET', url: '/api/me' });
    expect(unauth.statusCode).toBe(401);
    expect(unauth.json()).toEqual({
      error: { code: 'UNAUTHORIZED', message: 'Missing authentication token', details: null },
    });

    const missing = await app.inject({
      method: 'POST',
      url: '/api/eval/actors',
      payload: { riders: 1, restaurants: 1, customers: 1, near: { lat: 28.6, lng: 77.2 } },
    });
    expect(missing.statusCode).toBe(404);
    expect(missing.json().error.code).toBe('NOT_FOUND');

    await app.close();
  });

  it('accepts Bearer header and ?token= query param on protected routes', async () => {
    const config = loadConfig({ NODE_ENV: 'test', JWT_SECRET: secret, EVAL_MODE: 'true' });
    const { db } = makeMockDb();
    const app = await buildApp({ config, db, redis: makeMockRedis() });

    const token = signToken({ id: '22222222-2222-2222-2222-222222222222', role: 'customer' }, secret);

    const viaHeader = await app.inject({
      method: 'GET',
      url: '/api/me',
      headers: { authorization: `Bearer ${token}` },
    });
    expect(viaHeader.statusCode).toBe(200);
    expect(viaHeader.json().actor.role).toBe('customer');

    const viaQuery = await app.inject({
      method: 'GET',
      url: `/api/me?token=${token}`,
    });
    expect(viaQuery.statusCode).toBe(200);
    expect(viaQuery.json().actor.id).toBe('22222222-2222-2222-2222-222222222222');

    await app.close();
  });

  it('creates riders, restaurants, and customers via POST /api/eval/actors when EVAL_MODE=true', async () => {
    const config = loadConfig({ NODE_ENV: 'test', JWT_SECRET: secret, EVAL_MODE: 'true' });
    const { db, queries } = makeMockDb();
    const app = await buildApp({ config, db, redis: makeMockRedis() });

    const res = await app.inject({
      method: 'POST',
      url: '/api/eval/actors',
      payload: {
        riders: 2,
        restaurants: 1,
        customers: 3,
        near: { lat: 28.6139, lng: 77.209 },
        rider_capacity: 2,
      },
    });

    expect(res.statusCode).toBe(200);
    const body = res.json();
    expect(body.riders).toHaveLength(2);
    expect(body.restaurants).toHaveLength(1);
    expect(body.customers).toHaveLength(3);
    expect(body.riders[0].capacity).toBe(2);
    expect(verifyToken(body.riders[0].token, secret)).toEqual({
      id: body.riders[0].id,
      role: 'rider',
    });
    // Batched UNNEST inserts: 1 for users + 1 for riders = 2 queries total.
    expect(queries).toHaveLength(2);

    await app.close();
  });
});
