import type { FastifyInstance } from 'fastify';
import { z } from 'zod';
import { createAuthHook, requireActor, requireOwnerOrAdmin } from '../auth.js';
import type { AppConfig } from '../config.js';
import { computeEtaMinutes, type LatLng } from '../geo.js';
import { REDIS_KEYS, type RedisBundle } from '../redis.js';

const locationSchema = z.object({
  lat: z.number().min(-90).max(90),
  lng: z.number().min(-180).max(180),
});

export interface ActiveOrderMeta {
  order_id: string;
  status: string;
  restaurant_lat: number;
  restaurant_lng: number;
  delivery_lat: number;
  delivery_lng: number;
}

export async function getRiderLocation(redis: RedisBundle, riderId: string): Promise<LatLng | null> {
  const pos = await redis.client.geopos(REDIS_KEYS.riderGeo, riderId);
  const entry = pos?.[0];
  if (!entry || entry[0] == null || entry[1] == null) return null;
  const lng = Number(entry[0]);
  const lat = Number(entry[1]);
  if (!Number.isFinite(lat) || !Number.isFinite(lng)) return null;
  return { lat, lng };
}

export async function pruneOfflineRiders(redis: RedisBundle, offlineAfterSeconds: number, nowMs = Date.now()): Promise<number> {
  const cutoff = nowMs - offlineAfterSeconds * 1000;
  const stale = await redis.client.zrangebyscore(REDIS_KEYS.riderSeen, '-inf', cutoff);
  if (stale.length === 0) return 0;

  const pipe = redis.client.pipeline();
  pipe.zrem(REDIS_KEYS.riderGeo, ...stale);
  pipe.zrem(REDIS_KEYS.riderSeen, ...stale);
  await pipe.exec();
  return stale.length;
}

export async function cacheActiveOrderMeta(redis: RedisBundle, riderId: string, meta: ActiveOrderMeta) {
  const pipe = redis.client.pipeline();
  pipe.sadd(REDIS_KEYS.riderGeo + ':active:' + riderId, meta.order_id);
  pipe.set(`order:track_meta:${meta.order_id}`, JSON.stringify(meta), 'EX', 60 * 60 * 6);
  await pipe.exec();
}

export async function removeActiveOrderMeta(redis: RedisBundle, riderId: string, orderId: string) {
  const pipe = redis.client.pipeline();
  pipe.srem(REDIS_KEYS.riderGeo + ':active:' + riderId, orderId);
  pipe.del(`order:track_meta:${orderId}`);
  await pipe.exec();
}

export async function registerRiderLocationRoutes(
  app: FastifyInstance,
  deps: { config: AppConfig; redis: RedisBundle },
) {
  app.post(
    '/api/riders/:id/location',
    {
      preHandler: createAuthHook(deps.config.JWT_SECRET, ['rider', 'admin']),
      schema: {
        tags: ['riders'],
        summary: 'Ingest rider GPS ping directly into Redis GEO (never writes Postgres per ping)',
        security: [{ bearerAuth: [] }],
      },
    },
    async (req) => {
      const actor = requireActor(req);
      const { id } = z.object({ id: z.string().uuid() }).parse(req.params);
      requireOwnerOrAdmin(actor, id, 'rider location');

      const { lat, lng } = locationSchema.parse(req.body);
      const nowMs = Date.now();

      // Single Redis pipeline: zero Postgres writes on high-frequency pings.
      const pipe = deps.redis.client.pipeline();
      pipe.geoadd(REDIS_KEYS.riderGeo, lng, lat, id);
      pipe.zadd(REDIS_KEYS.riderSeen, nowMs, id);
      pipe.smembers(REDIS_KEYS.riderGeo + ':active:' + id);
      const results = await pipe.exec();

      const activeOrderIds = (results?.[2]?.[1] as string[] | undefined) ?? [];
      if (activeOrderIds.length > 0) {
        const metaRaw = await deps.redis.client.mget(activeOrderIds.map((oid) => `order:track_meta:${oid}`));
        const pubPipe = deps.redis.client.pipeline();
        activeOrderIds.forEach((oid, idx) => {
          const raw = metaRaw[idx];
          if (!raw) return;
          try {
            const meta = JSON.parse(raw) as ActiveOrderMeta;
            const eta = computeEtaMinutes(
              meta.status,
              { lat, lng },
              { lat: meta.restaurant_lat, lng: meta.restaurant_lng },
              { lat: meta.delivery_lat, lng: meta.delivery_lng },
            );
            pubPipe.publish(
              REDIS_KEYS.orderChannel(oid),
              JSON.stringify({
                type: 'location',
                order_id: oid,
                rider_id: id,
                lat,
                lng,
                eta_minutes: eta?.eta_minutes ?? null,
                distance_km: eta?.distance_km ?? null,
                ts: new Date(nowMs).toISOString(),
              }),
            );
          } catch {
            // Skip malformed cache entries without failing ping ingestion.
          }
        });
        await pubPipe.exec();
      }

      return { ok: true, rider_id: id, lat, lng, ts: nowMs };
    },
  );
}
