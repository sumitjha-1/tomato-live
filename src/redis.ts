import { Redis } from 'ioredis';

export const REDIS_KEYS = {
  riderGeo: 'riders:geo',
  riderSeen: 'riders:last_seen',
  orderChannel: (orderId: string) => `orders:${orderId}:events`,
};

export type RedisBundle = {
  client: Redis;
  subscriber: Redis;
  connectionOptions: { url: string; maxRetriesPerRequest: null };
  close: () => Promise<void>;
};

export function createRedis(redisUrl: string): RedisBundle {
  const client = new Redis(redisUrl, {
    maxRetriesPerRequest: 3,
    lazyConnect: true,
  });
  const subscriber = new Redis(redisUrl, {
    maxRetriesPerRequest: null,
    lazyConnect: true,
  });

  return {
    client,
    subscriber,
    // BullMQ requires maxRetriesPerRequest: null for blocking commands.
    connectionOptions: { url: redisUrl, maxRetriesPerRequest: null },
    close: async () => {
      await Promise.allSettled([client.quit(), subscriber.quit()]);
    },
  };
}
