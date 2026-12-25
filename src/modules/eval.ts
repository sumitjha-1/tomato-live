import crypto from 'node:crypto';
import type { FastifyInstance } from 'fastify';
import { z } from 'zod';
import { signToken } from '../auth.js';
import type { AppConfig } from '../config.js';
import type { Db } from '../db.js';

const evalActorsSchema = z.object({
  riders: z.number().int().min(0).max(500).default(0),
  restaurants: z.number().int().min(0).max(100).default(0),
  customers: z.number().int().min(0).max(1000).default(0),
  near: z.object({
    lat: z.number().min(-90).max(90),
    lng: z.number().min(-180).max(180),
  }),
  rider_capacity: z.number().int().min(1).max(10).default(2),
});

function jitter(center: number, spread = 0.015): number {
  return center + (Math.random() - 0.5) * 2 * spread;
}

export async function registerEvalRoutes(
  app: FastifyInstance,
  deps: { config: AppConfig; db: Db },
) {
  if (!deps.config.EVAL_MODE) return;

  app.post(
    '/api/eval/actors',
    {
      schema: {
        tags: ['eval'],
        summary: 'Create test actors with JWTs (EVAL_MODE=true only)',
        body: {
          type: 'object',
          required: ['near'],
          properties: {
            riders: { type: 'integer', minimum: 0, maximum: 500 },
            restaurants: { type: 'integer', minimum: 0, maximum: 100 },
            customers: { type: 'integer', minimum: 0, maximum: 1000 },
            near: {
              type: 'object',
              required: ['lat', 'lng'],
              properties: {
                lat: { type: 'number' },
                lng: { type: 'number' },
              },
            },
            rider_capacity: { type: 'integer', minimum: 1, maximum: 10, default: 2 },
          },
        },
        response: {
          200: {
            type: 'object',
            properties: {
              riders: {
                type: 'array',
                items: {
                  type: 'object',
                  properties: {
                    id: { type: 'string' },
                    token: { type: 'string' },
                    capacity: { type: 'integer' },
                  },
                },
              },
              restaurants: {
                type: 'array',
                items: {
                  type: 'object',
                  properties: {
                    id: { type: 'string' },
                    token: { type: 'string' },
                  },
                },
              },
              customers: {
                type: 'array',
                items: {
                  type: 'object',
                  properties: {
                    id: { type: 'string' },
                    token: { type: 'string' },
                  },
                },
              },
            },
          },
        },
      },
    },
    async (req, reply) => {
      const input = evalActorsSchema.parse(req.body);
      const riders: Array<{ id: string; token: string; capacity: number }> = [];
      const restaurants: Array<{ id: string; token: string }> = [];
      const customers: Array<{ id: string; token: string }> = [];

      await deps.db.withTx(async (client) => {
        const userIds: string[] = [];
        const userRoles: string[] = [];
        const userNames: string[] = [];
        const userLats: number[] = [];
        const userLngs: number[] = [];
        const riderIds: string[] = [];

        for (let i = 0; i < input.riders; i++) {
          const id = crypto.randomUUID();
          userIds.push(id);
          userRoles.push('rider');
          userNames.push(`eval-rider-${i + 1}`);
          userLats.push(jitter(input.near.lat));
          userLngs.push(jitter(input.near.lng));
          riderIds.push(id);
          riders.push({
            id,
            token: signToken({ id, role: 'rider' }, deps.config.JWT_SECRET),
            capacity: input.rider_capacity,
          });
        }

        for (let i = 0; i < input.restaurants; i++) {
          const id = crypto.randomUUID();
          userIds.push(id);
          userRoles.push('restaurant');
          userNames.push(`eval-restaurant-${i + 1}`);
          userLats.push(jitter(input.near.lat));
          userLngs.push(jitter(input.near.lng));
          restaurants.push({
            id,
            token: signToken({ id, role: 'restaurant' }, deps.config.JWT_SECRET),
          });
        }

        for (let i = 0; i < input.customers; i++) {
          const id = crypto.randomUUID();
          userIds.push(id);
          userRoles.push('customer');
          userNames.push(`eval-customer-${i + 1}`);
          userLats.push(jitter(input.near.lat));
          userLngs.push(jitter(input.near.lng));
          customers.push({
            id,
            token: signToken({ id, role: 'customer' }, deps.config.JWT_SECRET),
          });
        }

        if (userIds.length > 0) {
          await client.query(
            `INSERT INTO users (id, role, name, lat, lng)
             SELECT * FROM UNNEST($1::uuid[], $2::text[], $3::text[], $4::double precision[], $5::double precision[])`,
            [userIds, userRoles, userNames, userLats, userLngs],
          );
        }

        if (riderIds.length > 0) {
          await client.query(
            `INSERT INTO riders (id, capacity, load)
             SELECT id, $2::int, 0 FROM UNNEST($1::uuid[]) AS id`,
            [riderIds, input.rider_capacity],
          );
        }
      });

      return reply.status(200).send({ riders, restaurants, customers });
    },
  );
}
