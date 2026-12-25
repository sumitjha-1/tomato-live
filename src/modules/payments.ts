import crypto from 'node:crypto';
import type { FastifyInstance, FastifyRequest } from 'fastify';
import { z } from 'zod';
import type { AppConfig } from '../config.js';
import type { Db } from '../db.js';
import { AppError } from '../errors.js';

declare module 'fastify' {
  interface FastifyRequest {
    rawBody?: Buffer;
  }
}

const webhookSchema = z.object({
  id: z.string().min(1),
  type: z.literal('payment.succeeded'),
  data: z.object({
    order_id: z.string().uuid(),
    amount: z.number().nonnegative(),
  }),
});

export function signWebhookPayload(rawBody: string | Buffer, timestamp: number, secret: string): string {
  const bodyStr = Buffer.isBuffer(rawBody) ? rawBody.toString('utf8') : rawBody;
  const sig = crypto.createHmac('sha256', secret).update(`${timestamp}.${bodyStr}`).digest('hex');
  return `t=${timestamp},v1=${sig}`;
}

export function verifyWebhookSignature(
  headerValue: string | undefined,
  rawBody: Buffer,
  secret: string,
  nowSec = Math.floor(Date.now() / 1000),
  maxAgeSec = 300,
): boolean {
  if (!headerValue) return false;
  const parts = Object.fromEntries(
    headerValue.split(',').map((pair) => {
      const idx = pair.indexOf('=');
      if (idx === -1) return ['', ''];
      return [pair.slice(0, idx).trim(), pair.slice(idx + 1).trim()];
    }),
  );
  const tStr = parts.t;
  const v1 = parts.v1;
  if (!tStr || !v1 || !/^\d+$/.test(tStr) || !/^[0-9a-f]{64}$/i.test(v1)) {
    return false;
  }
  const ts = Number(tStr);
  if (Math.abs(nowSec - ts) > maxAgeSec) {
    return false;
  }
  const expectedHex = crypto
    .createHmac('sha256', secret)
    .update(`${tStr}.${rawBody.toString('utf8')}`)
    .digest('hex');
  const expectedBuf = Buffer.from(expectedHex, 'hex');
  const actualBuf = Buffer.from(v1, 'hex');
  if (expectedBuf.length !== actualBuf.length) return false;
  return crypto.timingSafeEqual(expectedBuf, actualBuf);
}

export async function registerPaymentRoutes(
  app: FastifyInstance,
  deps: {
    config: AppConfig;
    db: Db;
    onPaymentSucceeded?: (orderId: string) => Promise<void>;
  },
) {
  app.post(
    '/api/payments/webhook',
    {
      schema: {
        tags: ['payments'],
        summary: 'Verify HMAC-SHA256 payment webhook idempotently',
        headers: {
          type: 'object',
          properties: {
            'x-signature': { type: 'string' },
          },
        },
        body: {
          type: 'object',
          required: ['id', 'type', 'data'],
          properties: {
            id: { type: 'string' },
            type: { type: 'string', enum: ['payment.succeeded'] },
            data: {
              type: 'object',
              required: ['order_id', 'amount'],
              properties: {
                order_id: { type: 'string', format: 'uuid' },
                amount: { type: 'number' },
              },
            },
          },
        },
      },
    },
    async (req: FastifyRequest, reply) => {
      const rawBody = req.rawBody ?? Buffer.from(JSON.stringify(req.body ?? {}));
      const sigHeader = req.headers['x-signature'];
      const sig = Array.isArray(sigHeader) ? sigHeader[0] : sigHeader;

      if (!verifyWebhookSignature(sig, rawBody, deps.config.WEBHOOK_SECRET)) {
        throw new AppError(401, 'INVALID_SIGNATURE', 'Invalid or expired webhook signature');
      }

      const payload = webhookSchema.parse(req.body);
      const { id: eventId, type, data } = payload;

      await deps.db.withTx(async (client) => {
        // Insert first so replayed event_ids are rejected atomically without mutating orders.
        const evtRes = await client.query(
          `INSERT INTO payment_events (event_id, order_id, event_type, amount)
           VALUES ($1, $2, $3, $4)
           ON CONFLICT (event_id) DO NOTHING
           RETURNING event_id`,
          [eventId, data.order_id, type, data.amount],
        );
        if (evtRes.rowCount === 0) {
          throw new AppError(409, 'WEBHOOK_REPLAY', 'Webhook event already processed');
        }

        const orderRes = await client.query<{ id: string; total: string; status: string }>(
          `SELECT id, total, status FROM orders WHERE id = $1 FOR UPDATE`,
          [data.order_id],
        );
        if (orderRes.rowCount === 0) {
          throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found for payment webhook');
        }
        const order = orderRes.rows[0];
        if (order.status === 'CANCELLED') {
          throw new AppError(409, 'ORDER_CANCELLED', 'Cannot apply payment to a cancelled order');
        }
        if (Math.abs(Number(order.total) - data.amount) > 0.005) {
          throw new AppError(400, 'AMOUNT_MISMATCH', 'Payment amount does not match order total', {
            expected: Number(order.total),
            received: data.amount,
          });
        }

        await client.query(`UPDATE orders SET paid = TRUE, updated_at = now() WHERE id = $1`, [data.order_id]);
        await client.query(
          `INSERT INTO order_events (order_id, event_type, meta) VALUES ($1, 'PAYMENT_SUCCEEDED', $2)`,
          [data.order_id, JSON.stringify({ event_id: eventId, amount: data.amount })],
        );
      });

      if (deps.onPaymentSucceeded) {
        await deps.onPaymentSucceeded(data.order_id);
      }

      return reply.status(200).send({ received: true, event_id: eventId, order_id: data.order_id });
    },
  );
}
