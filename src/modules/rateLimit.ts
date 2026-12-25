import type { FastifyReply, FastifyRequest } from 'fastify';
import { AppError } from '../errors.js';
import type { RedisBundle } from '../redis.js';

// Per-user (not per-IP) rate limit so eval simulator running from 1 IP never gets throttled.
export function createUserRateLimiter(redis: RedisBundle, maxPerMin = 1200) {
  return async (req: FastifyRequest, reply: FastifyReply) => {
    const actor = req.actor;
    if (!actor || maxPerMin <= 0) return;

    const bucket = Math.floor(Date.now() / 60_000);
    const key = `ratelimit:${actor.id}:${bucket}`;
    const pipe = redis.client.pipeline();
    pipe.incr(key);
    pipe.expire(key, 120);
    const out = await pipe.exec();
    const count = Number(out?.[0]?.[1] ?? 0);

    reply.header('X-RateLimit-Limit', String(maxPerMin));
    reply.header('X-RateLimit-Remaining', String(Math.max(0, maxPerMin - count)));
    if (count > maxPerMin) {
      throw new AppError(429, 'RATE_LIMITED', 'Per-user rate limit exceeded', { limit: maxPerMin });
    }
  };
}
