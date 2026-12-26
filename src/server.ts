import path from 'node:path';
import { fileURLToPath } from 'node:url';
import cors from '@fastify/cors';
import swagger from '@fastify/swagger';
import swaggerUi from '@fastify/swagger-ui';
import Fastify, { type FastifyInstance, type preHandlerHookHandler } from 'fastify';
import { createAuthHook, requireActor } from './auth.js';
import { type AppConfig, loadConfig } from './config.js';
import { type Db, createDb } from './db.js';
import { AppError, errorHandler, formatError } from './errors.js';
import { type DispatchService, createDispatchService, registerDispatchRoutes } from './modules/dispatch.js';
import { registerEvalRoutes } from './modules/eval.js';
import { registerOrderRoutes } from './modules/orders.js';
import { registerPaymentRoutes } from './modules/payments.js';
import { createUserRateLimiter } from './modules/rateLimit.js';
import { cacheActiveOrderMeta, registerRiderLocationRoutes, removeActiveOrderMeta } from './modules/riders.js';
import { registerSupportRoutes } from './modules/support.js';
import { registerTrackingRoutes } from './modules/tracking.js';
import { REDIS_KEYS, type RedisBundle, createRedis } from './redis.js';

export interface AppDeps {
  config: AppConfig;
  db: Db;
  redis: RedisBundle;
  dispatch?: DispatchService;
  enableWorker?: boolean;
  enableSweeper?: boolean;
  enableRateLimit?: boolean;
}

export async function buildApp(deps: AppDeps): Promise<FastifyInstance> {
  const isTest = deps.config.NODE_ENV === 'test';
  const app = Fastify({
    logger: isTest
      ? false
      : {
          serializers: {
            req(request) {
              return {
                method: request.method,
                url: request.url.replace(/([?&]token=)[^&]*/gi, '$1[REDACTED]'),
                host: request.host,
                remoteAddress: request.ip,
              };
            },
          },
        },
  });

  // Preserve exact raw bytes for HMAC-SHA256 webhook verification before JSON parsing.
  app.addContentTypeParser('application/json', { parseAs: 'buffer' }, (req, body, done) => {
    const raw = Buffer.isBuffer(body) ? body : Buffer.from(body);
    req.rawBody = raw;
    if (raw.length === 0) {
      done(null, {});
      return;
    }
    try {
      done(null, JSON.parse(raw.toString('utf8')));
    } catch (err) {
      const parseErr = err as Error & { statusCode?: number; code?: string };
      parseErr.statusCode = 400;
      parseErr.code = 'INVALID_JSON';
      done(parseErr);
    }
  });

  app.setErrorHandler(errorHandler);
  app.setNotFoundHandler((req, reply) => {
    reply.status(404).send(formatError('NOT_FOUND', `Route ${req.method} ${req.url} not found`, null));
  });

  await app.register(cors, { origin: true });

  await app.register(swagger, {
    openapi: {
      openapi: '3.0.3',
      info: {
        title: 'Tomato Live API',
        description: 'Order dispatch and live tracking backend (India AI Open Round 2)',
        version: '1.0.0',
      },
      components: {
        securitySchemes: {
          bearerAuth: {
            type: 'http',
            scheme: 'bearer',
            bearerFormat: 'JWT',
          },
        },
      },
    },
  });

  

await app.register(swaggerUi, {
  routePrefix: '/docs',
  uiConfig: {
    urls: [
      {
        url: '/docs/json',
        name: 'Tomato Live API',
      },
    ],
    'urls.primaryName': 'Tomato Live API',
    docExpansion: 'list',
    deepLinking: true,
  },
});



  // Append per-user rate limiter right after route-level auth hook so req.actor is populated.
  const useRateLimit = deps.enableRateLimit ?? !isTest;
  if (useRateLimit && deps.config.RATE_LIMIT_PER_MIN > 0) {
    const rateLimiter = createUserRateLimiter(deps.redis, deps.config.RATE_LIMIT_PER_MIN);
    app.addHook('onRoute', (routeOptions) => {
      if (!routeOptions.preHandler) return;
      const existing: preHandlerHookHandler[] = Array.isArray(routeOptions.preHandler)
        ? routeOptions.preHandler
        : [routeOptions.preHandler];
      routeOptions.preHandler = [...existing, rateLimiter];
    });
  }

  const ownsDispatch = !deps.dispatch;
  const dispatch =
    deps.dispatch ??
    createDispatchService({
      config: deps.config,
      db: deps.db,
      redis: deps.redis,
      enableWorker: deps.enableWorker ?? !isTest,
      enableSweeper: deps.enableSweeper ?? !isTest,
    });

  if (ownsDispatch) {
    app.addHook('onClose', async () => {
      await dispatch.close();
    });
  }

  app.get(
    '/health',
    {
      schema: {
        tags: ['system'],
        summary: 'Liveness check',
      },
    },
    async () => ({ status: 'ok', eval_mode: deps.config.EVAL_MODE }),
  );

  app.get(
    '/api/me',
    {
      preHandler: createAuthHook(deps.config.JWT_SECRET),
      schema: {
        tags: ['auth'],
        summary: 'Return authenticated actor from JWT',
        security: [{ bearerAuth: [] }],
      },
    },
    async (req) => ({ actor: requireActor(req) }),
  );

  await registerEvalRoutes(app, { config: deps.config, db: deps.db });

  await registerOrderRoutes(app, {
    config: deps.config,
    db: deps.db,
    hooks: {
      onOrderReady: async (orderId) => {
        await dispatch.enqueueDispatch(orderId);
      },
      onStatusChanged: async (order, releasedRiderIds = []) => {
        if (order.status === 'PICKED_UP' && order.rider_id) {
          await cacheActiveOrderMeta(deps.redis, order.rider_id, {
            order_id: order.id,
            status: order.status,
            restaurant_lat: order.restaurant_lat,
            restaurant_lng: order.restaurant_lng,
            delivery_lat: order.delivery_lat,
            delivery_lng: order.delivery_lng,
          });
        }

        if (order.status === 'DELIVERED' || order.status === 'CANCELLED') {
          const toRemove = new Set(releasedRiderIds);
          if (order.rider_id) toRemove.add(order.rider_id);
          for (const riderId of toRemove) {
            await removeActiveOrderMeta(deps.redis, riderId, order.id);
          }
        }

        if (typeof deps.redis.client.publish === 'function') {
          await deps.redis.client.publish(
            REDIS_KEYS.orderChannel(order.id),
            JSON.stringify({
              type: 'status',
              order_id: order.id,
              status: order.status,
              rider_id: order.rider_id,
              ts: new Date().toISOString(),
            }),
          );
        }
      },
    },
  });

  await registerPaymentRoutes(app, {
    config: deps.config,
    db: deps.db,
    onPaymentSucceeded: async (orderId) => {
      if (typeof deps.redis.client.publish === 'function') {
        await deps.redis.client.publish(
          REDIS_KEYS.orderChannel(orderId),
          JSON.stringify({
            type: 'payment',
            order_id: orderId,
            paid: true,
            ts: new Date().toISOString(),
          }),
        );
      }
    },
  });

  await registerRiderLocationRoutes(app, { config: deps.config, redis: deps.redis });
  await registerDispatchRoutes(app, { config: deps.config, db: deps.db, redis: deps.redis });
  await registerTrackingRoutes(app, { config: deps.config, db: deps.db, redis: deps.redis });
  await registerSupportRoutes(app, { config: deps.config, db: deps.db, redis: deps.redis });

  return app;
}

async function main() {
  const config = loadConfig();
  const db = createDb(config.DATABASE_URL);
  const redis = createRedis(config.REDIS_URL);

  await db.runSchema();
  await redis.client.connect();

  const app = await buildApp({ config, db, redis });

  let shuttingDown = false;
  const shutdown = async () => {
    if (shuttingDown) return;
    shuttingDown = true;
    await app.close();
    await redis.close();
    await db.close();
    process.exit(0);
  };
  process.on('SIGINT', () => void shutdown());
  process.on('SIGTERM', () => void shutdown());

  await app.listen({ port: config.PORT, host: config.HOST });
}

const isEntrypoint = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isEntrypoint) {
  main().catch((err) => {
    if (err instanceof AppError) {
      console.error(err.code, err.message);
    } else {
      console.error(err);
    }
    process.exit(1);
  });
}
