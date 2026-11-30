import { AppConfig } from '../config/env.js';
import { StepName } from '../generated/prisma/enums.js';
import { computeBackoffMs } from '../pipeline/backoff.js';

export function workerOptionsFor(
  step: StepName,
  cfg: AppConfig,
): { concurrency: number; settings: { backoffStrategy: (attemptsMade: number) => number } } {
  return {
    concurrency: cfg[`CONCURRENCY_${step}`],
    settings: {
      backoffStrategy: (attemptsMade) =>
        Math.floor(
          computeBackoffMs(attemptsMade, { baseMs: cfg.BACKOFF_BASE_MS, maxMs: cfg.BACKOFF_MAX_MS }),
        ),
    },
  };
}
