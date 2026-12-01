import { InjectQueue } from '@nestjs/bullmq';
import { Inject, Injectable, Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Queue } from 'bullmq';
import { AppConfig } from '../config/env.js';
import { Prisma } from '../generated/prisma/client.js';
import { JobStatus, StepName, StepStatus } from '../generated/prisma/enums.js';
import { buildStepJobId } from '../pipeline/job-id.js';
import { jobTag } from '../pipeline/log-tag.js';
import { StepDispatcher } from '../pipeline/step-dispatcher.js';
import { NextStep, StepStateMachine } from '../pipeline/step-state-machine.js';
import { PrismaService } from '../prisma/prisma.service.js';
import { RENDER_PROVIDER } from '../providers/interfaces.js';
import type { RenderProvider } from '../providers/interfaces.js';
import { QUEUE_NAMES, QueueName } from '../queue/queue.constants.js';

export type QueueStats = {
  waiting: number;
  active: number;
  delayed: number;
  failed: number;
  completed: number;
};

export type PlatformStats = {
  queues: Record<QueueName, QueueStats>;
  db: { queued: number; oldestQueuedAgeMs: number | null };
};

type QueuedRow = {
  id: string;
  jobId: string;
  name: StepName;
  epoch: number;
  priority: number;
};
type StaleRow = { id: string; jobId: string };
type WaitingRow = { id: string; jobId: string; externalRequestId: string };

const PURGE_BATCH = 1000;
const PURGEABLE_JOB_STATUSES = [JobStatus.COMPLETED, JobStatus.CANCELLED];

async function countsOf(queue: Queue): Promise<QueueStats> {
  const counts = await queue.getJobCounts(
    'waiting',
    'prioritized',
    'active',
    'delayed',
    'failed',
    'completed',
  );
  return {
    waiting: counts.waiting + counts.prioritized,
    active: counts.active,
    delayed: counts.delayed,
    failed: counts.failed,
    completed: counts.completed,
  };
}

@Injectable()
export class MaintenanceService {
  private readonly logger = new Logger(MaintenanceService.name);

  constructor(
    private readonly prisma: PrismaService,
    private readonly stateMachine: StepStateMachine,
    private readonly dispatcher: StepDispatcher,
    private readonly config: ConfigService<AppConfig, true>,
    @Inject(RENDER_PROVIDER) private readonly renderer: RenderProvider,
    @InjectQueue(QUEUE_NAMES.MAINTENANCE)
    private readonly maintenanceQueue: Queue,
  ) {}

  async reconcileQueued(): Promise<number> {
    const staleMicros =
      2 * this.config.get('RECONCILE_INTERVAL_MS', { infer: true }) * 1000;
    const rows = await this.prisma.$queryRaw<QueuedRow[]>`
      SELECT s.id, s.job_id AS jobId, s.name, s.epoch, j.priority
      FROM video_job_steps s JOIN video_jobs j ON j.id = s.job_id
      WHERE s.status = ${StepStatus.QUEUED}
        AND s.updated_at < DATE_SUB(NOW(3), INTERVAL ${staleMicros} MICROSECOND)`;
    let readded = 0;
    for (const row of rows) {
      const existing = await this.dispatcher
        .queueOf(row.name)
        .getJob(buildStepJobId(row.id, row.epoch));
      if (existing) continue;
      await this.dispatcher.enqueueStep(row, row.priority);
      this.logger.log(
        `${jobTag({ jobId: row.jobId, stepName: row.name, epoch: row.epoch })} re-added missing step job`,
      );
      readded++;
    }
    return readded;
  }

  async recoverStaleLeases(): Promise<number> {
    const rows = await this.prisma.$queryRaw<StaleRow[]>`
      SELECT id, job_id AS jobId FROM video_job_steps
      WHERE status = ${StepStatus.RUNNING} AND claimed_until < NOW(3)`;
    let recovered = 0;
    for (const row of rows) {
      const outcome = await this.stateMachine.requeueStale(row.id);
      if (await this.enqueueRequeued(outcome)) {
        this.logger.warn(
          `${jobTag({ jobId: row.jobId })} stale lease on step ${row.id} ${outcome === 'dead_letter' ? 'dead-lettered' : 'requeued'}`,
        );
        recovered++;
      }
    }
    return recovered;
  }

  async resolveCallbackTimeouts(): Promise<number> {
    const timeoutMicros =
      this.config.get('CALLBACK_TIMEOUT_MS', { infer: true }) * 1000;
    const rows = await this.prisma.$queryRaw<WaitingRow[]>`
      SELECT id, job_id AS jobId, external_request_id AS externalRequestId FROM video_job_steps
      WHERE status = ${StepStatus.WAITING_CALLBACK} AND external_request_id IS NOT NULL
        AND updated_at < DATE_SUB(NOW(3), INTERVAL ${timeoutMicros} MICROSECOND)`;
    let resolved = 0;
    for (const row of rows) {
      if (await this.resolveTimedOut(row)) resolved++;
    }
    return resolved;
  }

  async purgeExpired(): Promise<number> {
    const retentionDays = this.config.get('RETENTION_DAYS', { infer: true });
    let purged = 0;
    for (;;) {
      const rows = await this.prisma.$queryRaw<Array<{ id: string }>>`
        SELECT id FROM video_jobs
        WHERE status IN (${Prisma.join(PURGEABLE_JOB_STATUSES)})
          AND COALESCE(completed_at, updated_at) < DATE_SUB(NOW(3), INTERVAL ${retentionDays} DAY)
        LIMIT ${PURGE_BATCH}`;
      if (rows.length === 0) return purged;
      const { count } = await this.prisma.videoJob.deleteMany({
        where: { id: { in: rows.map((row) => row.id) } },
      });
      purged += count;
      if (rows.length < PURGE_BATCH) return purged;
    }
  }

  async stats(): Promise<PlatformStats> {
    const [analyze, plan, review, render, publish, notify, maintenance, [db]] =
      await Promise.all([
        countsOf(this.dispatcher.queueOf(StepName.ANALYZE)),
        countsOf(this.dispatcher.queueOf(StepName.PLAN)),
        countsOf(this.dispatcher.queueOf(StepName.REVIEW)),
        countsOf(this.dispatcher.queueOf(StepName.RENDER)),
        countsOf(this.dispatcher.queueOf(StepName.PUBLISH)),
        countsOf(this.dispatcher.queueOf(StepName.NOTIFY)),
        countsOf(this.maintenanceQueue),
        this.prisma.$queryRaw<
          Array<{ queued: bigint; oldestAgeMs: bigint | null }>
        >`
          SELECT COUNT(*) AS queued,
                 TIMESTAMPDIFF(MICROSECOND, MIN(COALESCE(available_at, updated_at)), NOW(3)) DIV 1000 AS oldestAgeMs
          FROM video_job_steps WHERE status = ${StepStatus.QUEUED}`,
      ]);
    return {
      queues: {
        [QUEUE_NAMES.ANALYZE]: analyze,
        [QUEUE_NAMES.PLAN]: plan,
        [QUEUE_NAMES.REVIEW]: review,
        [QUEUE_NAMES.RENDER]: render,
        [QUEUE_NAMES.PUBLISH]: publish,
        [QUEUE_NAMES.NOTIFY]: notify,
        [QUEUE_NAMES.MAINTENANCE]: maintenance,
      },
      db: {
        queued: Number(db.queued),
        oldestQueuedAgeMs:
          db.oldestAgeMs === null ? null : Number(db.oldestAgeMs),
      },
    };
  }

  private async resolveTimedOut(row: WaitingRow): Promise<boolean> {
    const status = await this.renderer.getStatus(row.externalRequestId);
    const tag = jobTag({ jobId: row.jobId });
    if (status === 'unknown') {
      const outcome = await this.stateMachine.requeueWaitingCallback(row.id);
      const requeued = await this.enqueueRequeued(outcome);
      if (requeued) {
        this.logger.warn(
          `${tag} callback ${row.externalRequestId} timed out; step ${outcome === 'dead_letter' ? 'dead-lettered' : 'requeued'}`,
        );
      }
      return requeued;
    }
    const applied = await this.stateMachine.applyCallback(
      row.externalRequestId,
      status === 'succeeded'
        ? {
            status,
            outputUrl: `https://render.stub/${row.externalRequestId}.mp4`,
          }
        : { status, error: 'provider reported failure' },
    );
    if (applied.result !== 'applied') return false;
    this.logger.log(
      `${tag} callback ${row.externalRequestId} resolved from provider status ${status}`,
    );
    if (applied.next) {
      await this.dispatcher.enqueueStep(applied.next, applied.next.priority);
    }
    return true;
  }

  private async enqueueRequeued(
    outcome: NextStep | 'dead_letter' | null,
  ): Promise<boolean> {
    if (outcome === null) return false;
    if (outcome !== 'dead_letter') {
      await this.dispatcher.enqueueStep(outcome, outcome.priority);
    }
    return true;
  }
}
