import { Injectable } from '@nestjs/common';
import {
  AttemptOutcome,
  JobStatus,
  StepName,
} from '../generated/prisma/enums.js';
import { PrismaService } from '../prisma/prisma.service.js';

export type StepMetric = {
  attempts: number;
  completed: number;
  rateLimited: number;
  failed: { TRANSIENT: number; HANG: number; PERMANENT: number };
  failureRate: number | null;
  avgDurationMs: number | null;
  costCents: number;
};

export type StepMetrics = {
  steps: Record<StepName, StepMetric>;
  jobs: {
    total: number;
    byStatus: Record<JobStatus, number>;
    costCents: number;
  };
};

type AttemptRow = {
  name: StepName;
  outcome: AttemptOutcome | null;
  attempts: bigint;
  avgMs: bigint | null;
  cost: bigint;
};

type JobRow = { status: JobStatus; n: bigint };

function emptyStep(): StepMetric {
  return {
    attempts: 0,
    completed: 0,
    rateLimited: 0,
    failed: { TRANSIENT: 0, HANG: 0, PERMANENT: 0 },
    failureRate: null,
    avgDurationMs: null,
    costCents: 0,
  };
}

function emptySteps(): Record<StepName, StepMetric> {
  return {
    ANALYZE: emptyStep(),
    PLAN: emptyStep(),
    REVIEW: emptyStep(),
    RENDER: emptyStep(),
    PUBLISH: emptyStep(),
    NOTIFY: emptyStep(),
  };
}

function emptyByStatus(): Record<JobStatus, number> {
  return {
    QUEUED: 0,
    RUNNING: 0,
    WAITING_REVIEW: 0,
    COMPLETED: 0,
    DEAD_LETTER: 0,
    CANCELLED: 0,
  };
}

function applyAttemptRow(metric: StepMetric, row: AttemptRow): void {
  const count = Number(row.attempts);
  metric.attempts += count;
  metric.costCents += Number(row.cost);
  switch (row.outcome) {
    case AttemptOutcome.COMPLETED:
      metric.completed += count;
      metric.avgDurationMs = row.avgMs === null ? null : Number(row.avgMs);
      return;
    case AttemptOutcome.TRANSIENT:
      metric.failed.TRANSIENT += count;
      return;
    case AttemptOutcome.HANG:
      metric.failed.HANG += count;
      return;
    case AttemptOutcome.PERMANENT:
      metric.failed.PERMANENT += count;
      return;
    case AttemptOutcome.RATE_LIMITED:
      metric.rateLimited += count;
      return;
    case AttemptOutcome.CANCELLED:
    case null:
      return;
  }
}

function finalize(metric: StepMetric): void {
  const failed =
    metric.failed.TRANSIENT + metric.failed.HANG + metric.failed.PERMANENT;
  metric.failureRate = metric.attempts === 0 ? null : failed / metric.attempts;
}

@Injectable()
export class MetricsService {
  constructor(private readonly prisma: PrismaService) {}

  async steps(): Promise<StepMetrics> {
    const [attemptRows, jobRows] = await Promise.all([
      this.prisma.$queryRaw<AttemptRow[]>`
        SELECT s.name AS name, a.outcome AS outcome, COUNT(*) AS attempts,
               AVG(TIMESTAMPDIFF(MICROSECOND, a.started_at, a.finished_at)) DIV 1000 AS avgMs,
               CAST(SUM(a.cost_cents) AS SIGNED) AS cost
        FROM step_attempts a JOIN video_job_steps s ON s.id = a.step_id
        GROUP BY s.name, a.outcome`,
      this.prisma.$queryRaw<JobRow[]>`
        SELECT status, COUNT(*) AS n FROM video_jobs GROUP BY status`,
    ]);

    const steps = emptySteps();
    for (const row of attemptRows) applyAttemptRow(steps[row.name], row);
    let costCents = 0;
    for (const metric of Object.values(steps)) {
      finalize(metric);
      costCents += metric.costCents;
    }

    const byStatus = emptyByStatus();
    let total = 0;
    for (const row of jobRows) {
      const count = Number(row.n);
      byStatus[row.status] += count;
      total += count;
    }

    return { steps, jobs: { total, byStatus, costCents } };
  }
}
