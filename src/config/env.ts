import { hostname } from 'node:os';
import { z } from 'zod';

const positiveInt = (defaultValue: number) => z.coerce.number().int().positive().default(defaultValue);
const optionalUrl = z.preprocess((value) => (value === '' ? undefined : value), z.url().optional());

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
  CONCURRENCY_REVIEW: positiveInt(4),
  CONCURRENCY_RENDER: positiveInt(8),
  CONCURRENCY_PUBLISH: positiveInt(4),
  CONCURRENCY_NOTIFY: positiveInt(4),
  ATTEMPTS_ANALYZE: positiveInt(4),
  ATTEMPTS_PLAN: positiveInt(4),
  ATTEMPTS_REVIEW: positiveInt(4),
  ATTEMPTS_RENDER: positiveInt(4),
  ATTEMPTS_PUBLISH: positiveInt(4),
  ATTEMPTS_NOTIFY: positiveInt(4),
  TENANT_MAX_ACTIVE: positiveInt(2),
  TENANT_DEFER_MS: positiveInt(1000),
  RATE_LIMIT_PAUSE_MS: positiveInt(5000),
  RATE_LIMIT_ANALYZE_MAX: positiveInt(10),
  RATE_LIMIT_PLAN_MAX: positiveInt(20),
  RATE_LIMIT_REVIEW_MAX: positiveInt(50),
  RATE_LIMIT_RENDER_MAX: positiveInt(5),
  RATE_LIMIT_PUBLISH_MAX: positiveInt(10),
  RATE_LIMIT_NOTIFY_MAX: positiveInt(20),
  RATE_LIMIT_ANALYZE_DURATION_MS: positiveInt(1000),
  RATE_LIMIT_PLAN_DURATION_MS: positiveInt(1000),
  RATE_LIMIT_REVIEW_DURATION_MS: positiveInt(1000),
  RATE_LIMIT_RENDER_DURATION_MS: positiveInt(1000),
  RATE_LIMIT_PUBLISH_DURATION_MS: positiveInt(1000),
  RATE_LIMIT_NOTIFY_DURATION_MS: positiveInt(1000),
  ALERT_WEBHOOK_URL: optionalUrl,
});

export type AppConfig = z.infer<typeof envSchema>;

export function loadConfig(source: NodeJS.ProcessEnv): AppConfig {
  return envSchema.parse(source);
}
