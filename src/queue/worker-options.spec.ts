import { NestWorkerOptions } from '@nestjs/bullmq';
import { loadConfig } from '../config/env.js';
import { StepName } from '../generated/prisma/enums.js';
import { workerOptionsFor } from './worker-options.js';

const cfg = loadConfig({
  DATABASE_URL: 'mysql://u:p@localhost:3306/db',
  CONCURRENCY_RENDER: '3',
  BACKOFF_BASE_MS: '1000',
  BACKOFF_MAX_MS: '2500',
});

describe('workerOptionsFor', () => {
  it('uses the per-step concurrency', () => {
    expect(workerOptionsFor(StepName.RENDER, cfg).concurrency).toBe(3);
    expect(workerOptionsFor(StepName.ANALYZE, cfg).concurrency).toBe(2);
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
