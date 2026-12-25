import { Queue, Worker } from 'bullmq';
import type { FastifyInstance } from 'fastify';
import { z } from 'zod';
import { createAuthHook, requireActor, requireOwnerOrAdmin } from '../auth.js';
import type { AppConfig } from '../config.js';
import type { Db } from '../db.js';
import { AppError } from '../errors.js';
import { REDIS_KEYS, type RedisBundle } from '../redis.js';
import { type OrderRow, serializeOrder } from './orders.js';
import { cacheActiveOrderMeta, pruneOfflineRiders, removeActiveOrderMeta } from './riders.js';

export interface OfferRow {
  id: string;
  order_id: string;
  rider_id: string;
  round: number;
  status: 'pending' | 'accepted' | 'expired' | 'cancelled';
  expires_at: Date | string;
}

export interface DispatchJobs {
  enqueueDispatch: (orderId: string, delayMs?: number, attempt?: number) => Promise<void>;
  enqueueExpire: (offerId: string, orderId: string, riderId: string, delayMs: number) => Promise<void>;
}

export interface DispatchService extends DispatchJobs {
  dispatchOrder: (orderId: string, attempt?: number) => Promise<{ offered: boolean; riderId?: string; offerId?: string }>;
  expireOffer: (offerId: string) => Promise<{ expired: boolean }>;
  sweepOnce: () => Promise<{ prunedRiders: number; expiredOffers: number; requeuedOrders: number }>;
  close: () => Promise<void>;
}

export function createDispatchService(deps: {
  config: AppConfig;
  db: Db;
  redis: RedisBundle;
  enableWorker?: boolean;
  enableSweeper?: boolean;
}): DispatchService {
  const { config, db, redis } = deps;

  const queue =
    deps.enableWorker !== false
      ? new Queue('dispatch', {
          connection: redis.connectionOptions,
          defaultJobOptions: {
            removeOnComplete: 500,
            removeOnFail: 500,
          },
        })
      : null;

  async function enqueueDispatch(orderId: string, delayMs = 0, attempt = 0) {
    if (!queue) return;
    await queue.add(
      'dispatch-order',
      { orderId, attempt },
      {
        delay: delayMs,
        jobId: `dispatch-${orderId}-${attempt}-${Date.now()}`,
      },
    );
  }

  async function enqueueExpire(offerId: string, _orderId: string, _riderId: string, delayMs: number) {
    if (!queue) return;
    await queue.add(
      'expire-offer',
      { offerId },
      {
        delay: delayMs,
        jobId: `expire-${offerId}`,
      },
    );
  }

  async function dispatchOrder(orderId: string, attempt = 0) {
    const orderRes = await db.query<OrderRow>(`SELECT * FROM orders WHERE id = $1`, [orderId]);
    if (orderRes.rowCount === 0) return { offered: false };
    const order = orderRes.rows[0];
    if (order.status !== 'READY' || order.rider_id) return { offered: false };

    const liveRes = await db.query<{ id: string }>(
      `SELECT id FROM offers WHERE order_id = $1 AND status IN ('pending', 'accepted') LIMIT 1`,
      [orderId],
    );
    if (liveRes.rowCount && liveRes.rowCount > 0) return { offered: false };

    // Surge-aware bonus: widen search radius when waiting READY backlog spikes.
    const backlogRes = await db.query<{ cnt: string }>(
      `SELECT COUNT(*)::text AS cnt FROM orders WHERE status = 'READY' AND rider_id IS NULL`,
    );
    const backlog = Number(backlogRes.rows[0]?.cnt ?? 0);
    const searchRadiusKm = backlog >= 20 ? config.DISPATCH_RADIUS_KM * 2 : config.DISPATCH_RADIUS_KM;

    const triedRes = await db.query<{ rider_id: string }>(
      `SELECT rider_id FROM offers WHERE order_id = $1 AND round = $2`,
      [orderId, order.dispatch_round],
    );
    const tried = new Set(triedRes.rows.map((r) => r.rider_id));

    // GEOSEARCH returns nearest online riders sorted ascending by distance.
    const rawGeo = (await redis.client.geosearch(
      REDIS_KEYS.riderGeo,
      'FROMLONLAT',
      order.restaurant_lng,
      order.restaurant_lat,
      'BYRADIUS',
      searchRadiusKm,
      'km',
      'WITHDIST',
      'ASC',
      'COUNT',
      100,
    )) as Array<[string, string]>;

    const nowCutoff = Date.now() - config.RIDER_OFFLINE_SECONDS * 1000;
    const candidateIds: Array<{ id: string; distKm: number }> = [];
    if (rawGeo.length > 0) {
      const scores = await redis.client.zmscore(
        REDIS_KEYS.riderSeen,
        ...rawGeo.map(([rid]) => rid),
      );
      rawGeo.forEach(([rid, distStr], idx) => {
        const lastSeen = scores[idx] ? Number(scores[idx]) : 0;
        if (lastSeen >= nowCutoff && !tried.has(rid)) {
          candidateIds.push({ id: rid, distKm: Number(distStr) });
        }
      });
    }

    for (const candidate of candidateIds) {
      const outcome = await db.withTx(async (client) => {
        const freshOrder = await client.query<{ status: string; rider_id: string | null; dispatch_round: number }>(
          `SELECT status, rider_id, dispatch_round FROM orders WHERE id = $1 FOR UPDATE`,
          [orderId],
        );
        if (
          freshOrder.rowCount === 0 ||
          freshOrder.rows[0].status !== 'READY' ||
          freshOrder.rows[0].rider_id !== null
        ) {
          return { kind: 'stop' as const };
        }

        // Atomic capacity reservation: never exceeds capacity even under parallel dispatch.
        const capRes = await client.query<{ id: string; load: number; capacity: number }>(
          `UPDATE riders SET load = load + 1 WHERE id = $1 AND load < capacity RETURNING id, load, capacity`,
          [candidate.id],
        );
        if (capRes.rowCount === 0) {
          return { kind: 'skip' as const };
        }

        try {
          const offerRes = await client.query<OfferRow>(
            `INSERT INTO offers (order_id, rider_id, round, status, expires_at)
             VALUES ($1, $2, $3, 'pending', now() + ($4::text || ' seconds')::interval)
             RETURNING *`,
            [orderId, candidate.id, freshOrder.rows[0].dispatch_round, config.OFFER_TTL_SECONDS],
          );
          await client.query(
            `INSERT INTO order_events (order_id, event_type, actor_id, actor_role, meta)
             VALUES ($1, 'OFFER_CREATED', $2, 'rider', $3)`,
            [
              orderId,
              candidate.id,
              JSON.stringify({ offer_id: offerRes.rows[0].id, round: freshOrder.rows[0].dispatch_round, dist_km: candidate.distKm }),
            ],
          );
          return { kind: 'offered' as const, offer: offerRes.rows[0] };
        } catch (err) {
          const pgErr = err as { code?: string };
          // Partial unique index caught another parallel worker creating a live offer for this order.
          if (pgErr.code === '23505') {
            throw err;
          }
          throw err;
        }
      }).catch((err: { code?: string }) => {
        if (err.code === '23505') return { kind: 'stop' as const };
        throw err;
      });

      if (outcome.kind === 'stop') return { offered: false };
      if (outcome.kind === 'offered') {
        await enqueueExpire(outcome.offer.id, orderId, outcome.offer.rider_id, config.OFFER_TTL_SECONDS * 1000);
        return { offered: true, riderId: outcome.offer.rider_id, offerId: outcome.offer.id };
      }
    }

    // No untried free rider left: bump round if we tried riders; sweeper will retry.
    if (tried.size > 0 && candidateIds.length === 0) {
      await db.query(
        `UPDATE orders SET dispatch_round = dispatch_round + 1, updated_at = now()
         WHERE id = $1 AND status = 'READY' AND rider_id IS NULL`,
        [orderId],
      );
    }
    return { offered: false };
  }

  async function expireOffer(offerId: string) {
    const res = await db.withTx(async (client) => {
      // Conditional UPDATE guarantees accept vs expiry race has exactly one winner.
      const upd = await client.query<{ order_id: string; rider_id: string }>(
        `UPDATE offers
         SET status = 'expired', updated_at = now()
         WHERE id = $1 AND status = 'pending' AND expires_at <= now()
         RETURNING order_id, rider_id`,
        [offerId],
      );
      if (upd.rowCount === 0) return null;
      const { order_id: orderId, rider_id: riderId } = upd.rows[0];
      await client.query(`UPDATE riders SET load = GREATEST(load - 1, 0) WHERE id = $1`, [riderId]);
      await client.query(
        `INSERT INTO order_events (order_id, event_type, actor_id, actor_role, meta)
         VALUES ($1, 'OFFER_EXPIRED', $2, 'rider', $3)`,
        [orderId, riderId, JSON.stringify({ offer_id: offerId })],
      );
      return { orderId, riderId };
    });

    if (!res) return { expired: false };
    await removeActiveOrderMeta(redis, res.riderId, res.orderId);
    await enqueueDispatch(res.orderId, 0, 0);
    return { expired: true };
  }

  async function sweepOnce() {
    const prunedRiders = await pruneOfflineRiders(redis, config.RIDER_OFFLINE_SECONDS);

    const overdue = await db.query<{ id: string }>(
      `SELECT id FROM offers WHERE status = 'pending' AND expires_at <= now() LIMIT 100`,
    );
    let expiredOffers = 0;
    for (const row of overdue.rows) {
      const r = await expireOffer(row.id);
      if (r.expired) expiredOffers++;
    }

    const stuck = await db.query<{ id: string }>(
      `SELECT o.id FROM orders o
       WHERE o.status = 'READY'
         AND o.rider_id IS NULL
         AND NOT EXISTS (
           SELECT 1 FROM offers f
           WHERE f.order_id = o.id AND f.status IN ('pending', 'accepted')
         )
       LIMIT 100`,
    );
    for (const row of stuck.rows) {
      await enqueueDispatch(row.id, 0, 0);
    }

    return { prunedRiders, expiredOffers, requeuedOrders: stuck.rows.length };
  }

  const worker =
    deps.enableWorker !== false
      ? new Worker(
          'dispatch',
          async (job) => {
            if (job.name === 'dispatch-order') {
              await dispatchOrder(job.data.orderId, job.data.attempt ?? 0);
            } else if (job.name === 'expire-offer') {
              await expireOffer(job.data.offerId);
            }
          },
          {
            connection: redis.connectionOptions,
            concurrency: 16,
          },
        )
      : null;

  let sweeperTimer: NodeJS.Timeout | null = null;
  if (deps.enableSweeper !== false) {
    sweeperTimer = setInterval(() => {
      sweepOnce().catch((err) => console.error('[sweeper]', err));
    }, config.SWEEPER_INTERVAL_MS);
    sweeperTimer.unref();
  }

  return {
    enqueueDispatch,
    enqueueExpire,
    dispatchOrder,
    expireOffer,
    sweepOnce,
    close: async () => {
      if (sweeperTimer) clearInterval(sweeperTimer);
      await Promise.allSettled([worker?.close(), queue?.close()]);
    },
  };
}

export async function registerDispatchRoutes(
  app: FastifyInstance,
  deps: { config: AppConfig; db: Db; redis: RedisBundle },
) {
  app.get(
    '/api/riders/:id/offers',
    {
      preHandler: createAuthHook(deps.config.JWT_SECRET, ['rider', 'admin']),
      schema: {
        tags: ['dispatch'],
        summary: 'List live pending offers for a rider',
        security: [{ bearerAuth: [] }],
      },
    },
    async (req) => {
      const actor = requireActor(req);
      const { id } = z.object({ id: z.string().uuid() }).parse(req.params);
      requireOwnerOrAdmin(actor, id, 'rider offers');

      const res = await deps.db.query<{ offer_id: string; order_id: string }>(
        `SELECT id AS offer_id, order_id
         FROM offers
         WHERE rider_id = $1 AND status = 'pending' AND expires_at > now()
         ORDER BY created_at ASC`,
        [id],
      );
      return { offers: res.rows };
    },
  );

  app.post(
    '/api/riders/:id/offers/:offerId/accept',
    {
      preHandler: createAuthHook(deps.config.JWT_SECRET, ['rider', 'admin']),
      schema: {
        tags: ['dispatch'],
        summary: 'Accept a live offer atomically (repeat accept by same rider returns 200)',
        security: [{ bearerAuth: [] }],
      },
    },
    async (req) => {
      const actor = requireActor(req);
      const params = z.object({ id: z.string().uuid(), offerId: z.string().uuid() }).parse(req.params);
      requireOwnerOrAdmin(actor, params.id, 'rider offer');

      const outcome = await deps.db.withTx(async (client) => {
        // Conditional UPDATE guarantees accept vs expiry race has exactly one winner.
        const acc = await client.query<OfferRow>(
          `UPDATE offers
           SET status = 'accepted', updated_at = now()
           WHERE id = $1 AND rider_id = $2 AND status = 'pending' AND expires_at > now()
           RETURNING *`,
          [params.offerId, params.id],
        );

        if (acc.rowCount && acc.rowCount > 0) {
          const offer = acc.rows[0];
          const ordRes = await client.query<OrderRow>(
            `UPDATE orders SET rider_id = $2, updated_at = now()
             WHERE id = $1 AND status = 'READY'
             RETURNING *`,
            [offer.order_id, params.id],
          );
          if (ordRes.rowCount === 0) {
            throw new AppError(409, 'OFFER_EXPIRED', 'Order is no longer available for acceptance');
          }
          await client.query(
            `INSERT INTO order_events (order_id, event_type, actor_id, actor_role, meta)
             VALUES ($1, 'OFFER_ACCEPTED', $2, 'rider', $3)`,
            [offer.order_id, params.id, JSON.stringify({ offer_id: offer.id })],
          );
          return { offer, order: ordRes.rows[0], fresh: true };
        }

        const existingRes = await client.query<OfferRow>(`SELECT * FROM offers WHERE id = $1`, [params.offerId]);
        if (existingRes.rowCount === 0) {
          throw new AppError(404, 'OFFER_NOT_FOUND', 'Offer not found');
        }
        const existing = existingRes.rows[0];
        if (existing.rider_id !== params.id) {
          throw new AppError(403, 'FORBIDDEN', 'This offer belongs to another rider');
        }
        if (existing.status === 'accepted') {
          const ordRes = await client.query<OrderRow>(`SELECT * FROM orders WHERE id = $1`, [existing.order_id]);
          return { offer: existing, order: ordRes.rows[0], fresh: false };
        }
        throw new AppError(409, 'OFFER_EXPIRED', `Offer is ${existing.status} or expired`);
      });

      if (outcome.fresh) {
        await cacheActiveOrderMeta(deps.redis, params.id, {
          order_id: outcome.order.id,
          status: outcome.order.status,
          restaurant_lat: outcome.order.restaurant_lat,
          restaurant_lng: outcome.order.restaurant_lng,
          delivery_lat: outcome.order.delivery_lat,
          delivery_lng: outcome.order.delivery_lng,
        });
        await deps.redis.client.publish(
          REDIS_KEYS.orderChannel(outcome.order.id),
          JSON.stringify({
            type: 'status',
            order_id: outcome.order.id,
            status: outcome.order.status,
            rider_id: params.id,
            ts: new Date().toISOString(),
          }),
        );
      }

      return {
        offer_id: outcome.offer.id,
        status: outcome.offer.status,
        order: serializeOrder(outcome.order),
      };
    },
  );
}
