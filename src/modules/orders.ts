import crypto from 'node:crypto';
import type { FastifyInstance } from 'fastify';
import { z } from 'zod';
import { type Actor, createAuthHook, requireActor } from '../auth.js';
import type { AppConfig } from '../config.js';
import type { Db } from '../db.js';
import { AppError } from '../errors.js';

export type OrderStatus = 'PLACED' | 'ACCEPTED' | 'READY' | 'PICKED_UP' | 'DELIVERED' | 'CANCELLED';

export interface OrderRow {
  id: string;
  customer_id: string;
  restaurant_id: string;
  rider_id: string | null;
  status: OrderStatus;
  items: unknown;
  total: string | number;
  paid: boolean;
  idempotency_key: string;
  request_hash: string;
  delivery_lat: number;
  delivery_lng: number;
  restaurant_lat: number;
  restaurant_lng: number;
  dispatch_round: number;
  accepted_at: Date | string | null;
  ready_at: Date | string | null;
  picked_up_at: Date | string | null;
  delivered_at: Date | string | null;
  cancelled_at: Date | string | null;
  created_at: Date | string;
  updated_at: Date | string;
}

const itemSchema = z.object({
  name: z.string().min(1),
  qty: z.number().int().positive().default(1),
  price: z.number().nonnegative(),
});

const createOrderSchema = z.object({
  restaurant_id: z.string().uuid(),
  items: z.array(itemSchema).min(1),
  total: z.number().nonnegative().optional(),
  delivery_lat: z.number().min(-90).max(90).optional(),
  delivery_lng: z.number().min(-180).max(180).optional(),
  delivery_location: z
    .object({
      lat: z.number().min(-90).max(90),
      lng: z.number().min(-180).max(180),
    })
    .optional(),
});

const statusUpdateSchema = z.object({
  status: z.enum(['ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED']),
});

export function serializeOrder(row: OrderRow) {
  return {
    id: row.id,
    customer_id: row.customer_id,
    restaurant_id: row.restaurant_id,
    rider_id: row.rider_id,
    status: row.status,
    items: row.items,
    total: Number(row.total),
    paid: row.paid,
    delivery_lat: row.delivery_lat,
    delivery_lng: row.delivery_lng,
    restaurant_lat: row.restaurant_lat,
    restaurant_lng: row.restaurant_lng,
    accepted_at: row.accepted_at,
    ready_at: row.ready_at,
    picked_up_at: row.picked_up_at,
    delivered_at: row.delivered_at,
    cancelled_at: row.cancelled_at,
    created_at: row.created_at,
    updated_at: row.updated_at,
  };
}

function canonicalHash(data: unknown): string {
  const sortKeys = (val: unknown): unknown => {
    if (Array.isArray(val)) return val.map(sortKeys);
    if (val && typeof val === 'object') {
      return Object.keys(val as Record<string, unknown>)
        .sort()
        .reduce<Record<string, unknown>>((acc, k) => {
          acc[k] = sortKeys((val as Record<string, unknown>)[k]);
          return acc;
        }, {});
    }
    return val;
  };
  return crypto.createHash('sha256').update(JSON.stringify(sortKeys(data))).digest('hex');
}

export function canReadOrder(actor: Actor, order: OrderRow): boolean {
  if (actor.role === 'admin') return true;
  if (actor.role === 'customer' && order.customer_id === actor.id) return true;
  if (actor.role === 'restaurant' && order.restaurant_id === actor.id) return true;
  if (actor.role === 'rider' && order.rider_id === actor.id) return true;
  return false;
}

export interface OrderHooks {
  onOrderReady?: (orderId: string) => Promise<void>;
  onStatusChanged?: (order: OrderRow, releasedRiderIds?: string[]) => Promise<void>;
}

export async function registerOrderRoutes(
  app: FastifyInstance,
  deps: { config: AppConfig; db: Db; hooks?: OrderHooks },
) {
  app.post(
    '/api/orders',
    {
      preHandler: createAuthHook(deps.config.JWT_SECRET, ['customer', 'admin']),
      schema: {
        tags: ['orders'],
        summary: 'Create an order idempotently (requires Idempotency-Key header)',
        security: [{ bearerAuth: [] }],
        headers: {
          type: 'object',
          required: ['idempotency-key'],
          properties: { 'idempotency-key': { type: 'string' } },
        },
      },
    },
    async (req, reply) => {
      const actor = requireActor(req);
      const keyHeader = req.headers['idempotency-key'];
      const idempotencyKey = (Array.isArray(keyHeader) ? keyHeader[0] : keyHeader)?.trim();
      if (!idempotencyKey) {
        throw new AppError(400, 'MISSING_IDEMPOTENCY_KEY', 'Idempotency-Key header is required');
      }

      const input = createOrderSchema.parse(req.body);
      const computedTotal = Math.round(input.items.reduce((sum, it) => sum + it.qty * it.price, 0) * 100) / 100;
      if (input.total !== undefined && Math.abs(input.total - computedTotal) > 0.005) {
        throw new AppError(400, 'TOTAL_MISMATCH', 'Total does not match items');
      }
      const total = computedTotal;
      const requestHash = canonicalHash({
        restaurant_id: input.restaurant_id,
        items: input.items,
        total,
        delivery_lat: input.delivery_location?.lat ?? input.delivery_lat ?? null,
        delivery_lng: input.delivery_location?.lng ?? input.delivery_lng ?? null,
      });

      const result = await deps.db.withTx(async (client) => {
        const restRes = await client.query<{ id: string; lat: number | null; lng: number | null }>(
          `SELECT id, lat, lng FROM users WHERE id = $1 AND role = 'restaurant'`,
          [input.restaurant_id],
        );
        if (restRes.rowCount === 0) {
          throw new AppError(404, 'RESTAURANT_NOT_FOUND', 'Restaurant not found');
        }
        const custRes = await client.query<{ id: string; lat: number | null; lng: number | null }>(
          `SELECT id, lat, lng FROM users WHERE id = $1`,
          [actor.id],
        );
        const restaurant = restRes.rows[0];
        const customer = custRes.rows[0];

        const dLat = input.delivery_location?.lat ?? input.delivery_lat ?? customer?.lat ?? restaurant.lat ?? 28.6139;
        const dLng = input.delivery_location?.lng ?? input.delivery_lng ?? customer?.lng ?? restaurant.lng ?? 77.209;
        const rLat = restaurant.lat ?? dLat;
        const rLng = restaurant.lng ?? dLng;

        // ON CONFLICT guarantees parallel duplicate requests never create 2 orders.
        const ins = await client.query<OrderRow>(
          `INSERT INTO orders (
             customer_id, restaurant_id, status, items, total, paid,
             idempotency_key, request_hash,
             delivery_lat, delivery_lng, restaurant_lat, restaurant_lng
           ) VALUES ($1, $2, 'PLACED', $3, $4, FALSE, $5, $6, $7, $8, $9, $10)
           ON CONFLICT (customer_id, idempotency_key) DO NOTHING
           RETURNING *`,
          [actor.id, input.restaurant_id, JSON.stringify(input.items), total, idempotencyKey, requestHash, dLat, dLng, rLat, rLng],
        );

        if (ins.rowCount && ins.rowCount > 0) {
          const order = ins.rows[0];
          await client.query(
            `INSERT INTO order_events (order_id, event_type, actor_id, actor_role, meta)
             VALUES ($1, 'ORDER_PLACED', $2, $3, $4)`,
            [order.id, actor.id, actor.role, JSON.stringify({ total })],
          );
          return { order, created: true };
        }

        const existingRes = await client.query<OrderRow>(
          `SELECT * FROM orders WHERE customer_id = $1 AND idempotency_key = $2`,
          [actor.id, idempotencyKey],
        );
        const existing = existingRes.rows[0];
        if (existing.request_hash !== requestHash) {
          throw new AppError(
            409,
            'IDEMPOTENCY_CONFLICT',
            'Idempotency-Key was already used with a different request body',
          );
        }
        return { order: existing, created: false };
      });

      return reply.status(result.created ? 201 : 200).send(serializeOrder(result.order));
    },
  );

  app.get(
    '/api/orders/:id',
    {
      preHandler: createAuthHook(deps.config.JWT_SECRET),
      schema: {
        tags: ['orders'],
        summary: 'Get order details (owner or admin)',
        security: [{ bearerAuth: [] }],
      },
    },
    async (req) => {
      const actor = requireActor(req);
      const { id } = z.object({ id: z.string().uuid() }).parse(req.params);
      const res = await deps.db.query<OrderRow>(`SELECT * FROM orders WHERE id = $1`, [id]);
      if (res.rowCount === 0) {
        throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
      }
      const order = res.rows[0];
      if (!canReadOrder(actor, order)) {
        throw new AppError(403, 'FORBIDDEN', 'You do not have access to this order');
      }
      return serializeOrder(order);
    },
  );

  app.post(
    '/api/orders/:id/status',
    {
      preHandler: createAuthHook(deps.config.JWT_SECRET),
      schema: {
        tags: ['orders'],
        summary: 'Transition order state machine with strict role and payment checks',
        security: [{ bearerAuth: [] }],
      },
    },
    async (req) => {
      const actor = requireActor(req);
      const { id } = z.object({ id: z.string().uuid() }).parse(req.params);
      const { status: target } = statusUpdateSchema.parse(req.body);

      const { updated, releasedRiderIds } = await deps.db.withTx(async (client) => {
        const currentRes = await client.query<OrderRow>(`SELECT * FROM orders WHERE id = $1 FOR UPDATE`, [id]);
        if (currentRes.rowCount === 0) {
          throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
        }
        const current = currentRes.rows[0];
        const freedRiders: string[] = [];

        if (target === 'ACCEPTED') {
          if (actor.role !== 'restaurant' || current.restaurant_id !== actor.id) {
            throw new AppError(403, 'FORBIDDEN', 'Only the order restaurant can mark ACCEPTED');
          }
          if (current.status !== 'PLACED') {
            throw new AppError(409, 'INVALID_TRANSITION', `Cannot transition from ${current.status} to ACCEPTED`);
          }
          if (!current.paid) {
            throw new AppError(409, 'PAYMENT_REQUIRED', 'Order must be paid before ACCEPTED');
          }
          const upd = await client.query<OrderRow>(
            `UPDATE orders SET status = 'ACCEPTED', accepted_at = now(), updated_at = now()
             WHERE id = $1 AND status = 'PLACED' AND paid = TRUE
             RETURNING *`,
            [id],
          );
          if (upd.rowCount === 0) {
            throw new AppError(409, 'INVALID_TRANSITION', 'Order state changed concurrently');
          }
          await client.query(
            `INSERT INTO order_events (order_id, event_type, actor_id, actor_role) VALUES ($1, 'ORDER_ACCEPTED', $2, $3)`,
            [id, actor.id, actor.role],
          );
          return { updated: upd.rows[0], releasedRiderIds: freedRiders };
        }

        if (target === 'READY') {
          if (actor.role !== 'restaurant' || current.restaurant_id !== actor.id) {
            throw new AppError(403, 'FORBIDDEN', 'Only the order restaurant can mark READY');
          }
          if (current.status !== 'ACCEPTED') {
            throw new AppError(409, 'INVALID_TRANSITION', `Cannot transition from ${current.status} to READY`);
          }
          const upd = await client.query<OrderRow>(
            `UPDATE orders SET status = 'READY', ready_at = now(), updated_at = now()
             WHERE id = $1 AND status = 'ACCEPTED'
             RETURNING *`,
            [id],
          );
          if (upd.rowCount === 0) {
            throw new AppError(409, 'INVALID_TRANSITION', 'Order state changed concurrently');
          }
          await client.query(
            `INSERT INTO order_events (order_id, event_type, actor_id, actor_role) VALUES ($1, 'ORDER_READY', $2, $3)`,
            [id, actor.id, actor.role],
          );
          return { updated: upd.rows[0], releasedRiderIds: freedRiders };
        }

        if (target === 'PICKED_UP') {
          if (actor.role !== 'rider' || current.rider_id !== actor.id) {
            throw new AppError(403, 'FORBIDDEN', 'Only the assigned rider can mark PICKED_UP');
          }
          if (current.status !== 'READY') {
            throw new AppError(409, 'INVALID_TRANSITION', `Cannot transition from ${current.status} to PICKED_UP`);
          }
          const upd = await client.query<OrderRow>(
            `UPDATE orders SET status = 'PICKED_UP', picked_up_at = now(), updated_at = now()
             WHERE id = $1 AND status = 'READY' AND rider_id = $2
             RETURNING *`,
            [id, actor.id],
          );
          if (upd.rowCount === 0) {
            throw new AppError(409, 'INVALID_TRANSITION', 'Order state changed concurrently');
          }
          await client.query(
            `INSERT INTO order_events (order_id, event_type, actor_id, actor_role) VALUES ($1, 'ORDER_PICKED_UP', $2, $3)`,
            [id, actor.id, actor.role],
          );
          return { updated: upd.rows[0], releasedRiderIds: freedRiders };
        }

        if (target === 'DELIVERED') {
          if (actor.role !== 'rider' || current.rider_id !== actor.id) {
            throw new AppError(403, 'FORBIDDEN', 'Only the assigned rider can mark DELIVERED');
          }
          if (current.status !== 'PICKED_UP') {
            throw new AppError(409, 'INVALID_TRANSITION', `Cannot transition from ${current.status} to DELIVERED`);
          }
          const upd = await client.query<OrderRow>(
            `UPDATE orders SET status = 'DELIVERED', delivered_at = now(), updated_at = now()
             WHERE id = $1 AND status = 'PICKED_UP' AND rider_id = $2
             RETURNING *`,
            [id, actor.id],
          );
          if (upd.rowCount === 0) {
            throw new AppError(409, 'INVALID_TRANSITION', 'Order state changed concurrently');
          }
          await client.query(`UPDATE riders SET load = GREATEST(load - 1, 0) WHERE id = $1`, [actor.id]);
          freedRiders.push(actor.id);
          await client.query(
            `INSERT INTO order_events (order_id, event_type, actor_id, actor_role) VALUES ($1, 'ORDER_DELIVERED', $2, $3)`,
            [id, actor.id, actor.role],
          );
          return { updated: upd.rows[0], releasedRiderIds: freedRiders };
        }

        // CANCELLED rules: customer while PLACED; restaurant while PLACED/ACCEPTED; admin before PICKED_UP.
        if (actor.role === 'customer') {
          if (current.customer_id !== actor.id) {
            throw new AppError(403, 'FORBIDDEN', 'You do not own this order');
          }
          if (current.status !== 'PLACED') {
            throw new AppError(409, 'INVALID_TRANSITION', 'Customer can only cancel while PLACED');
          }
        } else if (actor.role === 'restaurant') {
          if (current.restaurant_id !== actor.id) {
            throw new AppError(403, 'FORBIDDEN', 'You do not own this order');
          }
          if (!['PLACED', 'ACCEPTED'].includes(current.status)) {
            throw new AppError(409, 'INVALID_TRANSITION', 'Restaurant can only cancel while PLACED or ACCEPTED');
          }
        } else if (actor.role === 'admin') {
          if (!['PLACED', 'ACCEPTED', 'READY'].includes(current.status)) {
            throw new AppError(409, 'INVALID_TRANSITION', `Admin cannot cancel order in status ${current.status}`);
          }
        } else {
          throw new AppError(403, 'FORBIDDEN', 'Riders cannot cancel orders');
        }

        const upd = await client.query<OrderRow>(
          `UPDATE orders SET status = 'CANCELLED', cancelled_at = now(), updated_at = now()
           WHERE id = $1 AND status IN ('PLACED', 'ACCEPTED', 'READY')
           RETURNING *`,
          [id],
        );
        if (upd.rowCount === 0) {
          throw new AppError(409, 'INVALID_TRANSITION', 'Order state changed concurrently');
        }

        // Cancel any live offer and release capacity exactly once per affected rider.
        const cancelledOffers = await client.query<{ rider_id: string }>(
          `UPDATE offers SET status = 'cancelled', updated_at = now()
           WHERE order_id = $1 AND status IN ('pending', 'accepted')
           RETURNING rider_id`,
          [id],
        );
        for (const row of cancelledOffers.rows) {
          await client.query(`UPDATE riders SET load = GREATEST(load - 1, 0) WHERE id = $1`, [row.rider_id]);
          freedRiders.push(row.rider_id);
        }

        await client.query(
          `INSERT INTO order_events (order_id, event_type, actor_id, actor_role) VALUES ($1, 'ORDER_CANCELLED', $2, $3)`,
          [id, actor.id, actor.role],
        );
        return { updated: upd.rows[0], releasedRiderIds: freedRiders };
      });

      // Dispatch job is always enqueued AFTER the DB commit, never inside the HTTP handler.
      if (target === 'READY' && deps.hooks?.onOrderReady) {
        await deps.hooks.onOrderReady(updated.id);
      }
      if (deps.hooks?.onStatusChanged) {
        await deps.hooks.onStatusChanged(updated, releasedRiderIds);
      }

      return serializeOrder(updated);
    },
  );
}
