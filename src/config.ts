import 'dotenv/config';
import { z } from 'zod';

const envSchema = z.object({
  PORT: z.coerce.number().int().positive().default(3000),
  HOST: z.string().default('0.0.0.0'),
  NODE_ENV: z.enum(['development', 'production', 'test']).default('development'),
  DATABASE_URL: z.string().min(1).default('postgres://postgres:postgres@localhost:5432/tomato_live'),
  REDIS_URL: z.string().min(1).default('redis://localhost:6379'),
  JWT_SECRET: z.string().min(16).default('dev_jwt_secret_change_me_in_production_32chars'),
  WEBHOOK_SECRET: z.string().min(1).default('whsec_aiopen_r2_test'),
  EVAL_MODE: z.string().default('false').transform((v) => v === 'true' || v === '1'),
  DISPATCH_RADIUS_KM: z.coerce.number().positive().default(5),
  OFFER_TTL_SECONDS: z.coerce.number().int().positive().default(30),
  RIDER_OFFLINE_SECONDS: z.coerce.number().int().positive().default(60),
  SWEEPER_INTERVAL_MS: z.coerce.number().int().positive().default(5000),
  RATE_LIMIT_PER_MIN: z.coerce.number().int().min(0).default(1200),
  OPENAI_API_KEY: z.string().optional().default(''),
  OPENAI_MODEL: z.string().default('gpt-4o-mini'),
  OPENAI_BASE_URL: z.string().default('https://api.openai.com/v1'),
});

export type AppConfig = z.infer<typeof envSchema>;

export function loadConfig(raw: NodeJS.ProcessEnv = process.env): AppConfig {
  return envSchema.parse(raw);
}
