import type { FastifyInstance } from 'fastify';
import { z } from 'zod';
import { createAuthHook, requireActor } from '../auth.js';
import type { AppConfig } from '../config.js';
import type { Db } from '../db.js';
import { AppError } from '../errors.js';
import { computeEtaMinutes } from '../geo.js';
import type { RedisBundle } from '../redis.js';
import { type OrderRow, canReadOrder } from './orders.js';
import { getRiderLocation } from './riders.js';

export type DelayReason =
  | 'PAYMENT_PENDING'
  | 'RESTAURANT_SLOW'
  | 'NO_RIDER_AVAILABLE'
  | 'RIDER_FAR'
  | 'NOT_DELAYED';

export interface SupportFacts {
  order_id: string;
  status: string;
  paid: boolean;
  total: number;
  rider_id: string | null;
  eta_minutes: number | null;
  distance_km: number | null;
  elapsed_minutes: number;
  delay_reason: DelayReason;
}

const askSchema = z.object({
  order_id: z.string().uuid(),
  question: z.string().min(1).max(1000),
});

export function classifyDelayReason(input: {
  status: string;
  paid: boolean;
  rider_id: string | null;
  eta_minutes: number | null;
  elapsed_minutes: number;
  accepted_elapsed_minutes: number | null;
}): DelayReason {
  if (input.status === 'DELIVERED' || input.status === 'CANCELLED') return 'NOT_DELAYED';
  if (input.status === 'PLACED' && !input.paid) return 'PAYMENT_PENDING';
  if (input.status === 'ACCEPTED' && (input.accepted_elapsed_minutes ?? input.elapsed_minutes) > 15) {
    return 'RESTAURANT_SLOW';
  }
  if (input.status === 'READY' && !input.rider_id) return 'NO_RIDER_AVAILABLE';
  if (input.rider_id && input.eta_minutes !== null && input.eta_minutes > 25) return 'RIDER_FAR';
  return 'NOT_DELAYED';
}

export function buildTemplateAnswer(facts: SupportFacts): string {
  switch (facts.delay_reason) {
    case 'PAYMENT_PENDING':
      return `Your order (${facts.order_id}) is in status PLACED because payment is still pending. Once payment succeeds, the restaurant can accept it.`;
    case 'RESTAURANT_SLOW':
      return `Your order (${facts.order_id}) is ACCEPTED and the restaurant is taking longer than usual (${facts.elapsed_minutes} min elapsed). Estimated ETA is ${facts.eta_minutes ?? 'unavailable'} min.`;
    case 'NO_RIDER_AVAILABLE':
      return `Your order (${facts.order_id}) is READY, and we are still assigning the nearest available rider (NO_RIDER_AVAILABLE).`;
    case 'RIDER_FAR':
      return `Your order (${facts.order_id}) is in status ${facts.status} with rider ${facts.rider_id} assigned. The rider is currently far (${facts.distance_km ?? '?'} km), ETA ${facts.eta_minutes ?? '?'} min.`;
    case 'NOT_DELAYED':
    default:
      if (facts.status === 'DELIVERED') return `Your order (${facts.order_id}) has been DELIVERED.`;
      if (facts.status === 'CANCELLED') return `Your order (${facts.order_id}) is CANCELLED.`;
      return `Your order (${facts.order_id}) is currently ${facts.status}${facts.eta_minutes !== null ? ` with an estimated ETA of ${facts.eta_minutes} minutes` : ''}. It is not currently delayed.`;
  }
}

async function callLlmWithTools(
  config: AppConfig,
  question: string,
  facts: SupportFacts,
): Promise<string | null> {
  if (!config.OPENAI_API_KEY) return null;

  const tools = [
    {
      type: 'function',
      function: {
        name: 'get_order_status',
        description: 'Fetch the caller-owned order status, payment state, and delay classification.',
        parameters: { type: 'object', properties: { order_id: { type: 'string' } }, required: ['order_id'] },
      },
    },
    {
      type: 'function',
      function: {
        name: 'get_rider_eta',
        description: 'Fetch the live distance and ETA in minutes for the assigned rider.',
        parameters: { type: 'object', properties: { order_id: { type: 'string' } }, required: ['order_id'] },
      },
    },
  ];

  const messages: Array<Record<string, unknown>> = [
    {
      role: 'system',
      content:
        'You are Tomato Live support. Always call the provided tools before answering. Never invent a status, rider, or ETA. Cite only exact values returned by the tools.',
    },
    { role: 'user', content: `Order ID: ${facts.order_id}\nQuestion: ${question}` },
  ];

  for (let turn = 0; turn < 3; turn++) {
    const res = await fetch(`${config.OPENAI_BASE_URL}/chat/completions`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${config.OPENAI_API_KEY}`,
      },
      body: JSON.stringify({
        model: config.OPENAI_MODEL,
        messages,
        tools,
        tool_choice: 'auto',
        temperature: 0,
      }),
      signal: AbortSignal.timeout(8000),
    });

    if (!res.ok) return null;
    const data = (await res.json()) as {
      choices?: Array<{
        message?: {
          content?: string | null;
          tool_calls?: Array<{ id: string; function: { name: string; arguments: string } }>;
        };
      }>;
    };
    const msg = data.choices?.[0]?.message;
    if (!msg) return null;

    if (!msg.tool_calls || msg.tool_calls.length === 0) {
      return msg.content?.trim() || null;
    }

    messages.push(msg);
    for (const tc of msg.tool_calls) {
      let toolResult: unknown;
      if (tc.function.name === 'get_order_status') {
        toolResult = {
          order_id: facts.order_id,
          status: facts.status,
          paid: facts.paid,
          total: facts.total,
          delay_reason: facts.delay_reason,
          elapsed_minutes: facts.elapsed_minutes,
        };
      } else if (tc.function.name === 'get_rider_eta') {
        toolResult = {
          order_id: facts.order_id,
          rider_id: facts.rider_id,
          eta_minutes: facts.eta_minutes,
          distance_km: facts.distance_km,
        };
      } else {
        toolResult = { error: 'Unknown tool' };
      }
      messages.push({
        role: 'tool',
        tool_call_id: tc.id,
        content: JSON.stringify(toolResult),
      });
    }
  }

  return null;
}

export async function registerSupportRoutes(
  app: FastifyInstance,
  deps: { config: AppConfig; db: Db; redis: RedisBundle },
) {
  app.post(
    '/api/support/ask',
    {
      preHandler: createAuthHook(deps.config.JWT_SECRET),
      schema: {
        tags: ['support'],
        summary: 'Grounded AI support assistant backed by real order facts and tool calls',
        security: [{ bearerAuth: [] }],
      },
    },
    async (req) => {
      const actor = requireActor(req);
      const input = askSchema.parse(req.body);

      const res = await deps.db.query<OrderRow>(`SELECT * FROM orders WHERE id = $1`, [input.order_id]);
      if (res.rowCount === 0) {
        throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
      }
      const order = res.rows[0];
      if (!canReadOrder(actor, order)) {
        throw new AppError(403, 'FORBIDDEN', 'You can only ask about your own orders');
      }

      const riderLoc = order.rider_id ? await getRiderLocation(deps.redis, order.rider_id) : null;
      const eta = computeEtaMinutes(
        order.status,
        riderLoc,
        { lat: order.restaurant_lat, lng: order.restaurant_lng },
        { lat: order.delivery_lat, lng: order.delivery_lng },
      );

      const nowMs = Date.now();
      const elapsedMinutes = Math.round(((nowMs - new Date(order.created_at).getTime()) / 60_000) * 10) / 10;
      const acceptedElapsed = order.accepted_at
        ? Math.round(((nowMs - new Date(order.accepted_at).getTime()) / 60_000) * 10) / 10
        : null;

      const delayReason = classifyDelayReason({
        status: order.status,
        paid: order.paid,
        rider_id: order.rider_id,
        eta_minutes: eta?.eta_minutes ?? null,
        elapsed_minutes: elapsedMinutes,
        accepted_elapsed_minutes: acceptedElapsed,
      });

      const facts: SupportFacts = {
        order_id: order.id,
        status: order.status,
        paid: order.paid,
        total: Number(order.total),
        rider_id: order.rider_id,
        eta_minutes: eta?.eta_minutes ?? null,
        distance_km: eta?.distance_km ?? null,
        elapsed_minutes: elapsedMinutes,
        delay_reason: delayReason,
      };

      let answer: string | null = null;
      let source: 'llm' | 'template' = 'template';
      try {
        answer = await callLlmWithTools(deps.config, input.question, facts);
        if (answer) source = 'llm';
      } catch {
        answer = null;
      }
      if (!answer) {
        answer = buildTemplateAnswer(facts);
      }

      return { answer, delay_reason: facts.delay_reason, facts, source };
    },
  );
}
