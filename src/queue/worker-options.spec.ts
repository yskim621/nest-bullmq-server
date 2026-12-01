import { NestWorkerOptions } from '@nestjs/bullmq';
import { loadConfig } from '../config/env.js';
import { StepName } from '../generated/prisma/enums.js';
import { workerOptionsFor } from './worker-options.js';

const cfg = loadConfig({
  DATABASE_URL: 'mysql://u:p@localhost:3306/db',
  CONCURRENCY_RENDER: '3',
  BACKOFF_BASE_MS: '1000',
  BACKOFF_MAX_MS: '2500',
  RATE_LIMIT_RENDER_MAX: '7',
  RATE_LIMIT_RENDER_DURATION_MS: '2000',
});

describe('workerOptionsFor', () => {
  it('uses the per-step concurrency', () => {
    expect(workerOptionsFor(StepName.RENDER, cfg).concurrency).toBe(3);
    expect(workerOptionsFor(StepName.ANALYZE, cfg).concurrency).toBe(2);
    expect(workerOptionsFor(StepName.REVIEW, cfg).concurrency).toBe(4);
  });

  it('uses the per-step rate limiter', () => {
    expect(workerOptionsFor(StepName.RENDER, cfg).limiter).toEqual({
      max: 7,
      duration: 2000,
    });
    expect(workerOptionsFor(StepName.REVIEW, cfg).limiter).toEqual({
      max: cfg.RATE_LIMIT_REVIEW_MAX,
      duration: cfg.RATE_LIMIT_REVIEW_DURATION_MS,
    });
    expect(workerOptionsFor(StepName.ANALYZE, cfg).limiter).toEqual({
      max: 10,
      duration: 1000,
    });
  });

  it('backoffStrategy returns an integer within [0, cap]', () => {
    const { backoffStrategy } = workerOptionsFor(StepName.PLAN, cfg).settings;
    for (let i = 0; i < 50; i += 1) {
      const delay = backoffStrategy(3);
      expect(Number.isInteger(delay)).toBe(true);
      expect(delay).toBeGreaterThanOrEqual(0);
      expect(delay).toBeLessThanOrEqual(2500);
    }
  });

  it('is assignable to NestWorkerOptions', () => {
    const options: NestWorkerOptions = workerOptionsFor(StepName.NOTIFY, cfg);
    expect(options.concurrency).toBe(4);
  });
});
