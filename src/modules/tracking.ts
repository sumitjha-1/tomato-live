import type { FastifyInstance } from 'fastify';
import { z } from 'zod';
import { createAuthHook, requireActor, requireOwnerOrAdmin } from '../auth.js';
import type { AppConfig } from '../config.js';
import type { Db } from '../db.js';
import { AppError } from '../errors.js';
import { computeEtaMinutes } from '../geo.js';
import { REDIS_KEYS, type RedisBundle } from '../redis.js';
import { type OrderRow, serializeOrder } from './orders.js';
import { getRiderLocation } from './riders.js';

function writeSseEvent(stream: NodeJS.WritableStream, event: string, data: unknown) {
  stream.write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
}

export async function registerTrackingRoutes(
  app: FastifyInstance,
  deps: { config: AppConfig; db: Db; redis: RedisBundle },
) {
  // Single shared Redis subscriber for all SSE viewers so connections stay O(1).
  type SseListener = (payload: string) => void;
  const listeners = new Map<string, Set<SseListener>>();
  let sharedSub: ReturnType<RedisBundle['subscriber']['duplicate']> | null = null;
  let sharedSubReady: Promise<ReturnType<RedisBundle['subscriber']['duplicate']>> | null = null;

  async function ensureSharedSub() {
    if (sharedSub) return sharedSub;
    if (!sharedSubReady) {
      sharedSubReady = (async () => {
        const sub = deps.redis.subscriber.duplicate();
        await sub.connect();
        sub.on('message', (ch: string, payload: string) => {
          const set = listeners.get(ch);
          if (!set) return;
          for (const fn of set) {
            fn(payload);
          }
        });
        sharedSub = sub;
        return sub;
      })().catch((err) => {
        sharedSubReady = null;
        throw err;
      });
    }
    return sharedSubReady;
  }

  async function addListener(channel: string, fn: SseListener) {
    const sub = await ensureSharedSub();
    let set = listeners.get(channel);
    if (!set) {
      set = new Set([fn]);
      listeners.set(channel, set);
      try {
        await sub.subscribe(channel);
      } catch (err) {
        set.delete(fn);
        if (set.size === 0) listeners.delete(channel);
        throw err;
      }
      return;
    }
    set.add(fn);
  }

  async function removeListener(channel: string, fn: SseListener) {
    const set = listeners.get(channel);
    if (!set) return;
    set.delete(fn);
    if (set.size === 0) {
      listeners.delete(channel);
      if (sharedSub) {
        await sharedSub.unsubscribe(channel).catch(() => {});
      }
    }
  }

  app.addHook('onClose', async () => {
    listeners.clear();
    if (sharedSub) {
      await sharedSub.quit().catch(() => {});
      sharedSub = null;
      sharedSubReady = null;
    }
  });

  app.get(
    '/api/orders/:id/track',
    {
      preHandler: createAuthHook(deps.config.JWT_SECRET),
      schema: {
        tags: ['tracking'],
        summary: 'Server-Sent Events live tracking stream (customer owner only)',
        security: [{ bearerAuth: [] }],
        querystring: {
          type: 'object',
          properties: { token: { type: 'string' } },
        },
      },
    },
    async (req, reply) => {
      const actor = requireActor(req);
      const { id } = z.object({ id: z.string().uuid() }).parse(req.params);

      const res = await deps.db.query<OrderRow>(`SELECT * FROM orders WHERE id = $1`, [id]);
      if (res.rowCount === 0) {
        throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
      }
      const order = res.rows[0];
      requireOwnerOrAdmin(actor, order.customer_id, 'order tracking stream');

      const riderLoc = order.rider_id ? await getRiderLocation(deps.redis, order.rider_id) : null;
      const eta = computeEtaMinutes(
        order.status,
        riderLoc,
        { lat: order.restaurant_lat, lng: order.restaurant_lng },
        { lat: order.delivery_lat, lng: order.delivery_lng },
      );

      reply.hijack();
      const raw = reply.raw;
      raw.writeHead(200, {
        'Content-Type': 'text/event-stream; charset=utf-8',
        'Cache-Control': 'no-cache, no-transform',
        Connection: 'keep-alive',
        'X-Accel-Buffering': 'no',
      });

      writeSseEvent(raw, 'snapshot', {
        ...serializeOrder(order),
        rider_location: riderLoc,
        eta_minutes: eta?.eta_minutes ?? null,
        distance_km: eta?.distance_km ?? null,
      });

      const channel = REDIS_KEYS.orderChannel(id);
      const onMessage: SseListener = (payload: string) => {
        if (raw.writableEnded) return;
        try {
          const evt = JSON.parse(payload) as { type?: string };
          writeSseEvent(raw, evt.type || 'update', evt);
        } catch {
          writeSseEvent(raw, 'update', { raw: payload });
        }
      };

      const heartbeat = setInterval(() => {
        if (!raw.writableEnded) {
          raw.write(': heartbeat\n\n');
        }
      }, 15_000);
      heartbeat.unref();

      let closed = false;
      const cleanup = async () => {
        if (closed) return;
        closed = true;
        clearInterval(heartbeat);
        await removeListener(channel, onMessage);
      };

      req.raw.on('close', () => {
        void cleanup();
      });

      if (req.raw.destroyed || raw.writableEnded) {
        await cleanup();
        return;
      }

      await addListener(channel, onMessage);
      if (closed) {
        await removeListener(channel, onMessage);
      }
    },
  );
}
