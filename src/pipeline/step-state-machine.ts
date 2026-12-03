import { Inject, Injectable, Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { messageOf } from '../common/error-message.js';
import { ALERT_SINK } from '../alerts/alert.types.js';
import type { AlertSink, DeadLetterAlert } from '../alerts/alert.types.js';
import { AppConfig } from '../config/env.js';
import { Prisma, VideoJob, VideoJobStep } from '../generated/prisma/client.js';
import {
  AttemptOutcome,
  FailureClass,
  JobStatus,
  ReviewDecisionKind,
  StepName,
  StepStatus,
} from '../generated/prisma/enums.js';
import { deriveJobStatus } from '../jobs/job-status.js';
import { PrismaService } from '../prisma/prisma.service.js';
import { STEP_COST_CENTS } from '../providers/costs.js';
import { computeBackoffMs } from './backoff.js';
import { STEP_ORDER, nextStep } from './step-order.js';
import { NON_TERMINAL_STEP_STATUSES } from './transitions.js';

type Tx = Prisma.TransactionClient;

export type NextStep = {
  id: string;
  jobId: string;
  name: StepName;
  epoch: number;
  priority: number;
};

export type CreateJobInput = {
  idempotencyKey: string;
  requestFingerprint: string;
  tenantId: string;
  reviewRequired: boolean;
  sourceUrl: string;
  title: string;
  options: Prisma.InputJsonValue | null;
  callbackUrl: string | null;
  priority: number;
  simulate: Prisma.InputJsonValue | null;
};

export type StepOwner = { workerId: string; attempt: number };

export type ClaimResult =
  | { claimed: true; step: VideoJobStep; attemptsTotal: number }
  | { claimed: false; reason: 'epoch' | 'not_claimable' };

export type AdvanceResult = { next: NextStep | null; jobCompleted: boolean };

export type FailDecision =
  { decision: 'retry'; availableAt: Date } | { decision: 'dead_letter' };

export type CallbackResult = {
  status: 'succeeded' | 'failed';
  outputUrl?: string;
  error?: string;
};

export type ReviewApproval = {
  plan: Prisma.InputJsonValue | null;
  note: string | null;
};

export type ApplyCallbackResult =
  | ({ result: 'applied' } & AdvanceResult)
  | { result: 'not_waiting' | 'not_found' };

type StepIdentity = Pick<VideoJobStep, 'id' | 'epoch' | 'attempt'>;
type DeadLetterStep = Pick<
  VideoJobStep,
  'id' | 'jobId' | 'name' | 'epoch' | 'attempt'
>;
type WithAlert<T> = { result: T; alert?: DeadLetterAlert };

const TX_OPTIONS = {
  isolationLevel: Prisma.TransactionIsolationLevel.ReadCommitted,
};
const CLEAR_CLAIM = Prisma.sql`claimed_by = NULL, claimed_until = NULL`;
const CLEAR_FAILURE = Prisma.sql`failure_class = NULL, last_error = NULL`;
const MAX_HANGS_PER_EPOCH = 2;
const TERMINAL_JOB_STATUSES: ReadonlySet<JobStatus> = new Set([
  JobStatus.COMPLETED,
  JobStatus.CANCELLED,
  JobStatus.DEAD_LETTER,
]);

@Injectable()
export class StepStateMachine {
  private readonly logger = new Logger(StepStateMachine.name);

  constructor(
    private readonly prisma: PrismaService,
    private readonly config: ConfigService<AppConfig, true>,
    @Inject(ALERT_SINK) private readonly alerts: AlertSink,
  ) {}

  createJob(
    input: CreateJobInput,
  ): Promise<{ job: VideoJob; firstStep: VideoJobStep }> {
    return this.prisma.$transaction(async (tx) => {
      const job = await tx.videoJob.create({
        data: {
          idempotencyKey: input.idempotencyKey,
          requestFingerprint: input.requestFingerprint,
          tenantId: input.tenantId,
          reviewRequired: input.reviewRequired,
          sourceUrl: input.sourceUrl,
          title: input.title,
          options: input.options ?? Prisma.DbNull,
          callbackUrl: input.callbackUrl,
          priority: input.priority,
          simulate: input.simulate ?? Prisma.DbNull,
          status: JobStatus.QUEUED,
          currentStep: STEP_ORDER[0],
          steps: {
            create: STEP_ORDER.map((name, index) => ({
              name,
              seq: index + 1,
              maxAttempts: this.config.get(`ATTEMPTS_${name}`, { infer: true }),
            })),
          },
        },
      });
      await tx.$executeRaw`
        UPDATE video_job_steps
        SET status = ${StepStatus.QUEUED}, available_at = NOW(3), updated_at = NOW(3)
        WHERE job_id = ${job.id} AND name = ${STEP_ORDER[0]}`;
      const firstStep = await tx.videoJobStep.findUniqueOrThrow({
        where: { jobId_name: { jobId: job.id, name: STEP_ORDER[0] } },
      });
      return { job, firstStep };
    }, TX_OPTIONS);
  }

  claim(
    stepId: string,
    expectedEpoch: number,
    workerId: string,
  ): Promise<ClaimResult> {
    return this.prisma.$transaction(async (tx) => {
      const affected = await tx.$executeRaw`
        UPDATE video_job_steps
        SET status = ${StepStatus.RUNNING}, attempt = attempt + 1, claimed_by = ${workerId},
            claimed_until = ${this.leaseExpiry()}, started_at = NOW(3), updated_at = NOW(3)
        WHERE id = ${stepId} AND epoch = ${expectedEpoch}
          AND (status = ${StepStatus.QUEUED}
            OR (status = ${StepStatus.RUNNING} AND claimed_until < NOW(3)))`;
      if (affected === 0) {
        const current = await tx.videoJobStep.findUnique({
          where: { id: stepId },
          select: { epoch: true },
        });
        const reason =
          current && current.epoch !== expectedEpoch
            ? 'epoch'
            : 'not_claimable';
        return { claimed: false, reason };
      }
      const step = await tx.videoJobStep.findUniqueOrThrow({
        where: { id: stepId },
      });
      await tx.stepAttempt.create({
        data: {
          stepId,
          attempt: step.attempt,
          epoch: step.epoch,
          workerId,
          startedAt: step.startedAt ?? undefined,
        },
      });
      const attemptsTotal = await tx.stepAttempt.count({ where: { stepId } });
      await this.syncJob(tx, step.jobId);
      return { claimed: true, step, attemptsTotal };
    }, TX_OPTIONS);
  }

  async heartbeat(
    stepId: string,
    workerId: string,
    attempt: number,
  ): Promise<boolean> {
    const affected = await this.prisma.$executeRaw`
      UPDATE video_job_steps
      SET claimed_until = ${this.leaseExpiry()}, updated_at = NOW(3)
      WHERE ${this.ownedBy(stepId, { workerId, attempt })}`;
    return affected > 0;
  }

  releaseClaim(stepId: string, owner: StepOwner): Promise<boolean> {
    return this.prisma.$transaction(async (tx) => {
      const step = await tx.videoJobStep.findUnique({
        where: { id: stepId },
        select: { jobId: true, epoch: true },
      });
      if (!step) return false;
      const affected = await tx.$executeRaw`
        UPDATE video_job_steps
        SET status = ${StepStatus.QUEUED}, attempt = attempt - 1, ${CLEAR_CLAIM},
            available_at = NOW(3), updated_at = NOW(3)
        WHERE ${this.ownedBy(stepId, owner)}`;
      if (affected === 0) return false;
      await tx.$executeRaw`
        DELETE FROM step_attempts
        WHERE step_id = ${stepId} AND epoch = ${step.epoch} AND attempt = ${owner.attempt}`;
      await this.syncJob(tx, step.jobId);
      return true;
    }, TX_OPTIONS);
  }

  async countActiveForTenant(
    tenantId: string,
    excludeJobId: string,
  ): Promise<number> {
    const rows = await this.prisma.$queryRaw<Array<{ n: bigint }>>`
      SELECT COUNT(*) AS n
      FROM video_job_steps s JOIN video_jobs j ON j.id = s.job_id
      WHERE j.tenant_id = ${tenantId} AND j.id <> ${excludeJobId} AND s.status = ${StepStatus.RUNNING}`;
    return Number(rows[0].n);
  }

  async isJobCancelled(jobId: string): Promise<boolean> {
    const job = await this.prisma.videoJob.findUnique({
      where: { id: jobId },
      select: { status: true },
    });
    return job?.status === JobStatus.CANCELLED;
  }

  complete(
    stepId: string,
    owner: StepOwner,
    output: Prisma.InputJsonValue,
    costCents = 0,
  ): Promise<AdvanceResult | null> {
    return this.prisma.$transaction(async (tx) => {
      const affected = await this.markCompleted(
        tx,
        this.ownedBy(stepId, owner),
        output,
      );
      if (affected === 0) return null;
      const step = await tx.videoJobStep.findUniqueOrThrow({
        where: { id: stepId },
      });
      await this.finishAttempt(
        tx,
        step,
        AttemptOutcome.COMPLETED,
        null,
        costCents,
      );
      return this.advance(tx, step);
    }, TX_OPTIONS);
  }

  fail(
    stepId: string,
    owner: StepOwner,
    failure: { failureClass: FailureClass; error: string },
  ): Promise<FailDecision | null> {
    return this.withDeadLetterAlert<FailDecision | null>(async (tx) => {
      const step = await tx.videoJobStep.findUnique({ where: { id: stepId } });
      if (!step || !this.isOwnedBy(step, owner)) return { result: null };
      const decision = await this.decideRetry(tx, step, failure.failureClass);
      const guard = this.ownedBy(stepId, owner);
      if (decision === 'dead_letter') {
        const dead = await this.markDeadLetter(
          tx,
          step,
          guard,
          failure.failureClass,
          failure.error,
        );
        return dead ? { result: { decision }, alert: dead } : { result: null };
      }
      const affected = await tx.$executeRaw`
        UPDATE video_job_steps
        SET status = ${StepStatus.QUEUED},
            available_at = DATE_ADD(NOW(3), INTERVAL ${this.backoffMicros(step.attempt)} MICROSECOND),
            ${CLEAR_CLAIM},
            failure_class = ${failure.failureClass}, last_error = ${failure.error}, updated_at = NOW(3)
        WHERE ${guard}`;
      if (affected === 0) return { result: null };
      await this.finishAttempt(tx, step, failure.failureClass, failure.error);
      await this.syncJob(tx, step.jobId);
      const updated = await tx.videoJobStep.findUniqueOrThrow({
        where: { id: stepId },
        select: { availableAt: true },
      });
      if (updated.availableAt === null)
        throw new Error(`available_at missing after retry of step ${stepId}`);
      return { result: { decision, availableAt: updated.availableAt } };
    });
  }

  markWaitingCallback(
    stepId: string,
    owner: StepOwner,
    externalRequestId: string,
  ): Promise<boolean> {
    return this.prisma.$transaction(async (tx) => {
      const affected = await tx.$executeRaw`
        UPDATE video_job_steps
        SET status = ${StepStatus.WAITING_CALLBACK}, external_request_id = ${externalRequestId}, updated_at = NOW(3)
        WHERE ${this.ownedBy(stepId, owner)}`;
      if (affected === 0) return false;
      const step = await tx.videoJobStep.findUniqueOrThrow({
        where: { id: stepId },
        select: { id: true, epoch: true, attempt: true },
      });
      await this.finishAttempt(tx, step, null, null);
      return true;
    }, TX_OPTIONS);
  }

  markWaitingReview(stepId: string, owner: StepOwner): Promise<boolean> {
    return this.prisma.$transaction(async (tx) => {
      const affected = await tx.$executeRaw`
        UPDATE video_job_steps
        SET status = ${StepStatus.WAITING_REVIEW}, ${CLEAR_CLAIM}, updated_at = NOW(3)
        WHERE ${this.ownedBy(stepId, owner)}`;
      if (affected === 0) return false;
      const step = await tx.videoJobStep.findUniqueOrThrow({
        where: { id: stepId },
        select: { id: true, epoch: true, attempt: true, jobId: true },
      });
      await this.finishAttempt(tx, step, null, null);
      await this.syncJob(tx, step.jobId);
      return true;
    }, TX_OPTIONS);
  }

  approveReview(
    jobId: string,
    input: ReviewApproval,
  ): Promise<AdvanceResult | 'not_waiting' | null> {
    return this.prisma.$transaction(async (tx) => {
      const review = await tx.videoJobStep.findUnique({
        where: { jobId_name: { jobId, name: StepName.REVIEW } },
      });
      if (!review) return null;
      if (review.status !== StepStatus.WAITING_REVIEW) return 'not_waiting';
      const plan = await tx.videoJobStep.findUnique({
        where: { jobId_name: { jobId, name: StepName.PLAN } },
        select: { id: true, output: true },
      });
      await tx.reviewDecision.create({
        data: {
          jobId,
          decision: ReviewDecisionKind.APPROVED,
          plan: input.plan ?? Prisma.DbNull,
          previousPlan: plan?.output ?? Prisma.DbNull,
          note: input.note,
        },
      });
      const planRevised = input.plan !== null && plan !== null;
      if (planRevised) {
        await tx.$executeRaw`
          UPDATE video_job_steps
          SET output = ${JSON.stringify(input.plan)}, updated_at = NOW(3)
          WHERE id = ${plan.id}`;
      }
      const output = JSON.stringify({ approved: true, planRevised });
      const affected = await tx.$executeRaw`
        UPDATE video_job_steps
        SET status = ${StepStatus.COMPLETED}, output = ${output},
            ${CLEAR_FAILURE}, finished_at = NOW(3), updated_at = NOW(3)
        WHERE id = ${review.id} AND status = ${StepStatus.WAITING_REVIEW}`;
      if (affected === 0) return 'not_waiting';
      await this.finishAttempt(tx, review, AttemptOutcome.COMPLETED, null);
      return this.advance(tx, review);
    }, TX_OPTIONS);
  }

  rejectReview(
    jobId: string,
    note: string | null,
  ): Promise<true | 'not_waiting' | null> {
    return this.prisma.$transaction(async (tx) => {
      const review = await tx.videoJobStep.findUnique({
        where: { jobId_name: { jobId, name: StepName.REVIEW } },
        select: { id: true, status: true },
      });
      if (!review) return null;
      if (review.status !== StepStatus.WAITING_REVIEW) return 'not_waiting';
      const affected = await tx.$executeRaw`
        UPDATE video_job_steps
        SET status = ${StepStatus.CANCELLED}, finished_at = NOW(3), updated_at = NOW(3)
        WHERE id = ${review.id} AND status = ${StepStatus.WAITING_REVIEW}`;
      if (affected === 0) return 'not_waiting';
      await tx.reviewDecision.create({
        data: { jobId, decision: ReviewDecisionKind.REJECTED, note },
      });
      await this.cancelRemaining(tx, jobId);
      return true;
    }, TX_OPTIONS);
  }

  applyCallback(
    externalRequestId: string,
    result: CallbackResult,
  ): Promise<ApplyCallbackResult> {
    return this.withDeadLetterAlert<ApplyCallbackResult>(async (tx) => {
      const step = await tx.videoJobStep.findFirst({
        where: { externalRequestId },
      });
      if (!step) return { result: { result: 'not_found' } };
      if (step.status !== StepStatus.WAITING_CALLBACK)
        return { result: { result: 'not_waiting' } };

      const guard = Prisma.sql`id = ${step.id} AND status = ${StepStatus.WAITING_CALLBACK}`;
      if (result.status === 'succeeded') {
        const affected = await this.markCompleted(tx, guard, {
          outputUrl: result.outputUrl ?? null,
        });
        if (affected === 0) return { result: { result: 'not_waiting' } };
        await this.finishAttempt(
          tx,
          step,
          AttemptOutcome.COMPLETED,
          null,
          STEP_COST_CENTS[step.name],
        );
        return {
          result: { result: 'applied', ...(await this.advance(tx, step)) },
        };
      }

      const error = result.error ?? 'callback failed';
      const dead = await this.markDeadLetter(
        tx,
        step,
        guard,
        FailureClass.PERMANENT,
        error,
      );
      if (!dead) return { result: { result: 'not_waiting' } };
      return {
        result: { result: 'applied', next: null, jobCompleted: false },
        alert: dead,
      };
    });
  }

  requeueWaitingCallback(
    stepId: string,
  ): Promise<NextStep | 'dead_letter' | null> {
    return this.withDeadLetterAlert(async (tx) => {
      const step = await tx.videoJobStep.findUnique({ where: { id: stepId } });
      if (!step || step.status !== StepStatus.WAITING_CALLBACK)
        return { result: null };
      return this.requeueOrDeadLetter(
        tx,
        step,
        Prisma.sql`status = ${StepStatus.WAITING_CALLBACK}`,
        FailureClass.TRANSIENT,
        'callback timeout',
      );
    });
  }

  requeueStale(stepId: string): Promise<NextStep | 'dead_letter' | null> {
    return this.withDeadLetterAlert(async (tx) => {
      const step = await tx.videoJobStep.findUnique({ where: { id: stepId } });
      if (!step || step.status !== StepStatus.RUNNING) return { result: null };
      return this.requeueOrDeadLetter(
        tx,
        step,
        Prisma.sql`status = ${StepStatus.RUNNING} AND claimed_until < NOW(3)`,
        FailureClass.HANG,
        'stale lease',
      );
    });
  }

  retryDeadLetter(stepId: string): Promise<NextStep | null> {
    return this.prisma.$transaction(async (tx) => {
      const affected = await tx.$executeRaw`
        UPDATE video_job_steps
        SET status = ${StepStatus.QUEUED}, epoch = epoch + 1, attempt = 0, available_at = NOW(3),
            ${CLEAR_FAILURE}, ${CLEAR_CLAIM}, finished_at = NULL, updated_at = NOW(3)
        WHERE id = ${stepId} AND status = ${StepStatus.DEAD_LETTER}`;
      if (affected === 0) return null;
      const step = await tx.videoJobStep.findUniqueOrThrow({
        where: { id: stepId },
        select: { id: true, name: true, epoch: true, jobId: true },
      });
      const job = await this.syncJob(tx, step.jobId);
      return {
        id: step.id,
        jobId: step.jobId,
        name: step.name,
        epoch: step.epoch,
        priority: job.priority,
      };
    }, TX_OPTIONS);
  }

  discardDeadLetter(stepId: string): Promise<boolean> {
    return this.prisma.$transaction(async (tx) => {
      const step = await tx.videoJobStep.findUnique({
        where: { id: stepId },
        select: { status: true, jobId: true },
      });
      if (!step || step.status !== StepStatus.DEAD_LETTER) return false;
      await this.cancelRemaining(tx, step.jobId);
      return true;
    }, TX_OPTIONS);
  }

  cancelJob(jobId: string): Promise<{
    cancelled: boolean;
    removable: Array<{
      id: string;
      jobId: string;
      name: StepName;
      epoch: number;
    }>;
  }> {
    return this.prisma.$transaction(async (tx) => {
      const job = await tx.videoJob.findUnique({
        where: { id: jobId },
        select: { status: true },
      });
      if (!job || TERMINAL_JOB_STATUSES.has(job.status))
        return { cancelled: false, removable: [] };
      const removable = await tx.videoJobStep.findMany({
        where: { jobId, status: StepStatus.QUEUED },
        select: { id: true, jobId: true, name: true, epoch: true },
      });
      await this.cancelRemaining(tx, jobId);
      return { cancelled: true, removable };
    }, TX_OPTIONS);
  }

  private async advance(tx: Tx, step: VideoJobStep): Promise<AdvanceResult> {
    const nextName = nextStep(step.name);
    if (nextName === null) {
      await this.syncJob(tx, step.jobId);
      return { next: null, jobCompleted: true };
    }
    await tx.$executeRaw`
      UPDATE video_job_steps
      SET status = ${StepStatus.QUEUED}, available_at = NOW(3), updated_at = NOW(3)
      WHERE job_id = ${step.jobId} AND name = ${nextName} AND status = ${StepStatus.PENDING}`;
    const next = await tx.videoJobStep.findUniqueOrThrow({
      where: { jobId_name: { jobId: step.jobId, name: nextName } },
      select: { id: true, jobId: true, name: true, epoch: true },
    });
    const job = await this.syncJob(tx, step.jobId);
    return { next: { ...next, priority: job.priority }, jobCompleted: false };
  }

  private async requeueOrDeadLetter(
    tx: Tx,
    step: VideoJobStep,
    guard: Prisma.Sql,
    failureClass: FailureClass,
    error: string,
  ): Promise<WithAlert<NextStep | 'dead_letter' | null>> {
    const fullGuard = Prisma.sql`id = ${step.id} AND ${guard}`;
    if (step.attempt >= step.maxAttempts) {
      const dead = await this.markDeadLetter(
        tx,
        step,
        fullGuard,
        failureClass,
        error,
      );
      return dead ? { result: 'dead_letter', alert: dead } : { result: null };
    }
    const affected = await tx.$executeRaw`
      UPDATE video_job_steps
      SET status = ${StepStatus.QUEUED}, epoch = epoch + 1, ${CLEAR_CLAIM},
          available_at = NOW(3), failure_class = ${failureClass}, last_error = ${error}, updated_at = NOW(3)
      WHERE ${fullGuard}`;
    if (affected === 0) return { result: null };
    await this.finishAttempt(tx, step, failureClass, error);
    const job = await this.syncJob(tx, step.jobId);
    return {
      result: {
        id: step.id,
        jobId: step.jobId,
        name: step.name,
        epoch: step.epoch + 1,
        priority: job.priority,
      },
    };
  }

  private markCompleted(
    tx: Tx,
    guard: Prisma.Sql,
    output: Prisma.InputJsonValue,
  ): Promise<number> {
    return tx.$executeRaw`
      UPDATE video_job_steps
      SET status = ${StepStatus.COMPLETED}, output = ${JSON.stringify(output)},
          ${CLEAR_FAILURE}, ${CLEAR_CLAIM}, finished_at = NOW(3), updated_at = NOW(3)
      WHERE ${guard}`;
  }

  private async markDeadLetter(
    tx: Tx,
    step: DeadLetterStep,
    guard: Prisma.Sql,
    failureClass: FailureClass,
    error: string,
  ): Promise<DeadLetterAlert | null> {
    const affected = await tx.$executeRaw`
      UPDATE video_job_steps
      SET status = ${StepStatus.DEAD_LETTER}, ${CLEAR_CLAIM}, finished_at = NOW(3),
          failure_class = ${failureClass}, last_error = ${error}, updated_at = NOW(3)
      WHERE ${guard}`;
    if (affected === 0) return null;
    await this.finishAttempt(tx, step, failureClass, error);
    const job = await this.syncJob(tx, step.jobId);
    return this.deadLetterAlert(step, job.tenantId, failureClass, error);
  }

  private async withDeadLetterAlert<T>(
    run: (tx: Tx) => Promise<WithAlert<T>>,
  ): Promise<T> {
    const { result, alert } = await this.prisma.$transaction(run, TX_OPTIONS);
    if (alert) this.notifyDeadLetter(alert);
    return result;
  }

  private notifyDeadLetter(alert: DeadLetterAlert): void {
    void this.alerts
      .deadLetter(alert)
      .catch((error: unknown) =>
        this.logger.error(
          `dead-letter alert for job ${alert.jobId} step ${alert.stepId} failed: ${messageOf(error)}`,
        ),
      );
  }

  private deadLetterAlert(
    step: DeadLetterStep,
    tenantId: string,
    failureClass: FailureClass,
    error: string,
  ): DeadLetterAlert {
    return {
      jobId: step.jobId,
      tenantId,
      stepId: step.id,
      stepName: step.name,
      epoch: step.epoch,
      attempt: step.attempt,
      failureClass,
      error,
      at: new Date(),
    };
  }

  private async cancelRemaining(tx: Tx, jobId: string): Promise<void> {
    await tx.$executeRaw`
      UPDATE video_job_steps
      SET status = ${StepStatus.CANCELLED}, ${CLEAR_CLAIM},
          finished_at = NOW(3), updated_at = NOW(3)
      WHERE job_id = ${jobId} AND status IN (${Prisma.join(NON_TERMINAL_STEP_STATUSES)})`;
    await this.syncJob(tx, jobId, JobStatus.CANCELLED);
  }

  private async syncJob(
    tx: Tx,
    jobId: string,
    forced?: JobStatus,
  ): Promise<Pick<VideoJob, 'status' | 'priority' | 'tenantId'>> {
    const job = await tx.videoJob.findUniqueOrThrow({
      where: { id: jobId },
      select: { status: true, priority: true, tenantId: true },
    });
    const steps = await tx.videoJobStep.findMany({
      where: { jobId },
      orderBy: { seq: 'asc' },
      select: { name: true, status: true },
    });
    const status =
      forced ?? deriveJobStatus(steps, job.status === JobStatus.CANCELLED);
    const currentStep =
      steps.find((s) => s.status !== StepStatus.COMPLETED)?.name ?? null;
    const completedAt =
      status === JobStatus.COMPLETED
        ? Prisma.sql`NOW(3)`
        : Prisma.sql`completed_at`;
    await tx.$executeRaw`
      UPDATE video_jobs
      SET status = ${status}, current_step = ${currentStep}, completed_at = ${completedAt}, updated_at = NOW(3)
      WHERE id = ${jobId}`;
    return job;
  }

  private async decideRetry(
    tx: Tx,
    step: VideoJobStep,
    failureClass: FailureClass,
  ): Promise<'retry' | 'dead_letter'> {
    if (failureClass === FailureClass.PERMANENT) return 'dead_letter';
    if (failureClass === FailureClass.HANG) {
      const priorHangs = await tx.stepAttempt.count({
        where: {
          stepId: step.id,
          epoch: step.epoch,
          outcome: AttemptOutcome.HANG,
        },
      });
      if (priorHangs + 1 > MAX_HANGS_PER_EPOCH) return 'dead_letter';
    }
    return step.attempt >= step.maxAttempts ? 'dead_letter' : 'retry';
  }

  private async finishAttempt(
    tx: Tx,
    step: StepIdentity,
    outcome: AttemptOutcome | null,
    error: string | null,
    costCents = 0,
  ): Promise<void> {
    await tx.$executeRaw`
      UPDATE step_attempts
      SET finished_at = NOW(3), outcome = ${outcome}, error = ${error}, cost_cents = ${costCents}
      WHERE step_id = ${step.id} AND epoch = ${step.epoch} AND attempt = ${step.attempt}`;
  }

  private ownedBy(stepId: string, owner: StepOwner): Prisma.Sql {
    return Prisma.sql`id = ${stepId} AND status = ${StepStatus.RUNNING} AND claimed_by = ${owner.workerId} AND attempt = ${owner.attempt}`;
  }

  private isOwnedBy(step: VideoJobStep, owner: StepOwner): boolean {
    return (
      step.status === StepStatus.RUNNING &&
      step.claimedBy === owner.workerId &&
      step.attempt === owner.attempt
    );
  }

  private leaseExpiry(): Prisma.Sql {
    const micros = this.config.get('LEASE_MS', { infer: true }) * 1000;
    return Prisma.sql`DATE_ADD(NOW(3), INTERVAL ${micros} MICROSECOND)`;
  }

  private backoffMicros(attempt: number): number {
    const ms = computeBackoffMs(attempt, {
      baseMs: this.config.get('BACKOFF_BASE_MS', { infer: true }),
      maxMs: this.config.get('BACKOFF_MAX_MS', { infer: true }),
    });
    return Math.round(ms * 1000);
  }
}
