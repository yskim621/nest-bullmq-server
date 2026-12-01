import { Test } from '@nestjs/testing';
import {
  AttemptOutcome,
  JobStatus,
  StepName,
} from '../generated/prisma/enums.js';
import { PrismaService } from '../prisma/prisma.service.js';
import { MetricsService } from './metrics.service.js';

const STEP_NAMES = Object.values(StepName).sort();
const JOB_STATUSES = Object.values(JobStatus).sort();

async function build() {
  const prisma = { $queryRaw: vi.fn().mockResolvedValue([]) };
  const moduleRef = await Test.createTestingModule({
    providers: [MetricsService, { provide: PrismaService, useValue: prisma }],
  }).compile();
  return { service: moduleRef.get(MetricsService), prisma };
}

const attemptRow = (
  name: StepName,
  outcome: AttemptOutcome | null,
  attempts: number,
  avgMs: number | null,
  cost: number,
) => ({
  name,
  outcome,
  attempts: BigInt(attempts),
  avgMs: avgMs === null ? null : BigInt(avgMs),
  cost: BigInt(cost),
});

describe('MetricsService.steps', () => {
  it('returns every step and job status with zero counts and null rates when there is no data', async () => {
    const { service } = await build();

    const metrics = await service.steps();

    expect(Object.keys(metrics.steps).sort()).toEqual(STEP_NAMES);
    for (const name of STEP_NAMES) {
      expect(metrics.steps[name]).toEqual({
        attempts: 0,
        completed: 0,
        rateLimited: 0,
        failed: { TRANSIENT: 0, HANG: 0, PERMANENT: 0 },
        failureRate: null,
        avgDurationMs: null,
        costCents: 0,
      });
    }
    expect(Object.keys(metrics.jobs.byStatus).sort()).toEqual(JOB_STATUSES);
    expect(metrics.jobs).toEqual({
      total: 0,
      byStatus: {
        QUEUED: 0,
        RUNNING: 0,
        WAITING_REVIEW: 0,
        COMPLETED: 0,
        DEAD_LETTER: 0,
        CANCELLED: 0,
      },
      costCents: 0,
    });
  });

  it('converts bigint aggregates to numbers, splits failures by class and derives the failure rate', async () => {
    const { service, prisma } = await build();
    prisma.$queryRaw
      .mockResolvedValueOnce([
        attemptRow(StepName.PLAN, AttemptOutcome.COMPLETED, 1, 12, 1),
        attemptRow(StepName.PLAN, AttemptOutcome.PERMANENT, 1, 40, 0),
        attemptRow(StepName.ANALYZE, AttemptOutcome.COMPLETED, 2, 100, 10),
        attemptRow(StepName.ANALYZE, AttemptOutcome.TRANSIENT, 3, 5, 0),
        attemptRow(StepName.ANALYZE, AttemptOutcome.HANG, 1, 300, 0),
        attemptRow(StepName.ANALYZE, AttemptOutcome.RATE_LIMITED, 1, 0, 0),
        attemptRow(StepName.ANALYZE, null, 1, null, 0),
        attemptRow(StepName.RENDER, AttemptOutcome.COMPLETED, 1, 250, 20),
      ])
      .mockResolvedValueOnce([
        { status: JobStatus.COMPLETED, n: BigInt(1) },
        { status: JobStatus.DEAD_LETTER, n: BigInt(1) },
      ]);

    const metrics = await service.steps();

    expect(metrics.steps.PLAN).toEqual({
      attempts: 2,
      completed: 1,
      rateLimited: 0,
      failed: { TRANSIENT: 0, HANG: 0, PERMANENT: 1 },
      failureRate: 0.5,
      avgDurationMs: 12,
      costCents: 1,
    });
    expect(metrics.steps.ANALYZE).toEqual({
      attempts: 8,
      completed: 2,
      rateLimited: 1,
      failed: { TRANSIENT: 3, HANG: 1, PERMANENT: 0 },
      failureRate: 0.5,
      avgDurationMs: 100,
      costCents: 10,
    });
    expect(metrics.steps.RENDER.costCents).toBe(20);
    expect(metrics.steps.RENDER.failureRate).toBe(0);
    expect(metrics.steps.REVIEW).toEqual({
      attempts: 0,
      completed: 0,
      rateLimited: 0,
      failed: { TRANSIENT: 0, HANG: 0, PERMANENT: 0 },
      failureRate: null,
      avgDurationMs: null,
      costCents: 0,
    });
    expect(metrics.jobs).toEqual({
      total: 2,
      byStatus: {
        QUEUED: 0,
        RUNNING: 0,
        WAITING_REVIEW: 0,
        COMPLETED: 1,
        DEAD_LETTER: 1,
        CANCELLED: 0,
      },
      costCents: 31,
    });
    expect(Number.isInteger(metrics.steps.ANALYZE.attempts)).toBe(true);
    expect(typeof metrics.jobs.total).toBe('number');
  });
});
