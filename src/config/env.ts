import { hostname } from 'node:os';
import { z } from 'zod';

const positiveInt = (defaultValue: number) => z.coerce.number().int().positive().default(defaultValue);

export const envSchema = z.object({
  PORT: positiveInt(3200),
  DATABASE_URL: z.string().min(1),
  REDIS_HOST: z.string().min(1).default('127.0.0.1'),
  REDIS_PORT: positiveInt(6379),
  QUEUE_PREFIX: z.string().min(1).default('nq'),
  APP_ROLE: z.enum(['api', 'worker', 'all']).default('all'),
  WORKER_ID: z.string().min(1).default(() => `${hostname()}:${process.pid}`),
  STEP_TIMEOUT_MS: positiveInt(60000),
  LEASE_MS: positiveInt(30000),
  HEARTBEAT_MS: positiveInt(10000),
  CALLBACK_TIMEOUT_MS: positiveInt(30000),
  RECONCILE_INTERVAL_MS: positiveInt(15000),
  RETENTION_DAYS: positiveInt(7),
  BACKOFF_BASE_MS: positiveInt(1000),
  BACKOFF_MAX_MS: positiveInt(60000),
  CONCURRENCY_ANALYZE: positiveInt(2),
  CONCURRENCY_PLAN: positiveInt(2),
  CONCURRENCY_RENDER: positiveInt(8),
  CONCURRENCY_PUBLISH: positiveInt(4),
  CONCURRENCY_NOTIFY: positiveInt(4),
  ATTEMPTS_ANALYZE: positiveInt(4),
  ATTEMPTS_PLAN: positiveInt(4),
  ATTEMPTS_RENDER: positiveInt(4),
  ATTEMPTS_PUBLISH: positiveInt(4),
  ATTEMPTS_NOTIFY: positiveInt(4),
});

export type AppConfig = z.infer<typeof envSchema>;

export function loadConfig(source: NodeJS.ProcessEnv): AppConfig {
  return envSchema.parse(source);
}
