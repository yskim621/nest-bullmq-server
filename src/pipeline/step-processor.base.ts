import { WorkerHost } from '@nestjs/bullmq';
import { Injectable, Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { DelayedError, Job, UnrecoverableError } from 'bullmq';
import { AppConfig } from '../config/env.js';
import { Prisma, VideoJob, VideoJobStep } from '../generated/prisma/client.js';
import { StepName } from '../generated/prisma/enums.js';
import { SimulateOptions, simulateSchema } from '../jobs/jobs.schemas.js';
import { PrismaService } from '../prisma/prisma.service.js';
import { JOB_NAMES } from '../queue/queue.constants.js';
import { HangError, TransientError } from './errors.js';
import { classifyFailure, isRateLimited } from './failure-classifier.js';
import { parseStepJobId } from './job-id.js';
import { jobTag } from './log-tag.js';
import { StepDispatcher } from './step-dispatcher.js';
import { StepOwner, StepStateMachine } from './step-state-machine.js';

export type StepContext = {
  job: VideoJob;
  step: VideoJobStep;
  attempt: number;
  attemptsTotal: number;
  simulate: SimulateOptions | null;
  signal: AbortSignal;
  correlationId: string;
};

export type StepOutcome =
  | { kind: 'completed'; output: Prisma.InputJsonValue; costCents?: number }
  | { kind: 'waiting_review' }
  | {
      kind: 'waiting_callback';
      externalRequestId: string;
      afterCommit: (signal: AbortSignal) => Promise<void>;
    };

export type StepJobData = { stepId: string; jobId: string };

export type StepJob = Pick<
  Job<StepJobData>,
  'name' | 'data' | 'opts' | 'moveToDelayed'
>;

function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function withTimeout<T>(
  promise: Promise<T>,
  signal: AbortSignal,
  timeoutMs: number,
): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const onAbort = () =>
      reject(new HangError(`step did not finish within ${timeoutMs}ms`));
    if (signal.aborted) {
      onAbort();
      return;
    }
    signal.addEventListener('abort', onAbort, { once: true });
    void promise
      .then(resolve, reject)
      .finally(() => signal.removeEventListener('abort', onAbort));
  });
}

@Injectable()
export abstract class StepProcessorBase extends WorkerHost {
  protected readonly logger = new Logger(this.constructor.name);
  abstract readonly stepName: StepName;

  constructor(
    protected readonly prisma: PrismaService,
    protected readonly stateMachine: StepStateMachine,
    protected readonly dispatcher: StepDispatcher,
    protected readonly config: ConfigService<AppConfig, true>,
  ) {
    super();
  }

  abstract run(ctx: StepContext): Promise<StepOutcome>;

  process(job: Job<StepJobData>, token?: string): Promise<void> {
    return this.processStep(job, token);
  }

  async processStep(job: StepJob, token?: string): Promise<void> {
    if (job.name !== JOB_NAMES.STEP) {
      throw new UnrecoverableError(
        `unexpected job name "${job.name}" on ${this.stepName} queue`,
      );
    }
    const parsed =
      job.opts.jobId === undefined ? null : parseStepJobId(job.opts.jobId);
    if (!parsed) {
      throw new UnrecoverableError(`malformed step jobId "${job.opts.jobId}"`);
    }

    const queuedTag = jobTag({
      jobId: job.data.jobId,
      stepName: this.stepName,
      epoch: parsed.epoch,
    });
    const row = await this.prisma.videoJobStep.findUnique({
      where: { id: job.data.stepId },
      include: { job: true },
    });
    if (!row) {
      this.logger.warn(
        `${queuedTag} step ${job.data.stepId} not found; skipping`,
      );
      return;
    }
    if (row.epoch !== parsed.epoch) {
      this.logger.log(
        `${queuedTag} step ${row.id} is at epoch ${row.epoch}, job carries ${parsed.epoch}; skipping stale job`,
      );
      return;
    }

    const active = await this.stateMachine.countActiveForTenant(
      row.job.tenantId,
      row.jobId,
    );
    const maxActive = this.config.get('TENANT_MAX_ACTIVE', { infer: true });
    if (active >= maxActive) {
      const deferMs = this.config.get('TENANT_DEFER_MS', { infer: true });
      this.logger.log(
        `${queuedTag} tenant ${row.job.tenantId} has ${active} running steps (max ${maxActive}); step ${row.id} deferred ${deferMs}ms`,
      );
      await this.defer(
        job,
        token,
        deferMs,
        `${queuedTag} tenant gate for step ${row.id}`,
      );
    }

    const workerId = this.config.get('WORKER_ID', { infer: true });
    const claimed = await this.stateMachine.claim(
      row.id,
      parsed.epoch,
      workerId,
    );
    if (!claimed.claimed) {
      this.logger.log(
        `${queuedTag} step ${row.id} not claimed (${claimed.reason}); skipping`,
      );
      return;
    }
    const step = claimed.step;
    const owner: StepOwner = { workerId, attempt: step.attempt };
    const tag = jobTag({
      jobId: step.jobId,
      stepName: step.name,
      epoch: step.epoch,
      attempt: step.attempt,
    });
    const heartbeat = this.startHeartbeat(step.id, owner, tag);
    try {
      if (await this.stateMachine.isJobCancelled(step.jobId)) {
        this.logger.log(`${tag} job cancelled; abandoning step ${step.id}`);
        return;
      }
      const simulate = simulateSchema.nullable().parse(row.job.simulate);
      const timeoutMs = this.config.get('STEP_TIMEOUT_MS', { infer: true });
      const signal = AbortSignal.timeout(timeoutMs);
      const outcome = await withTimeout(
        this.run({
          job: row.job,
          step,
          attempt: step.attempt,
          attemptsTotal: claimed.attemptsTotal,
          simulate,
          signal,
          correlationId: step.jobId,
        }),
        signal,
        timeoutMs,
      );
      await this.settle(step.id, owner, outcome, signal, tag);
    } catch (error) {
      await this.handleFailure(step.id, owner, error, job, token, tag);
    } finally {
      clearInterval(heartbeat);
    }
  }

  private async settle(
    stepId: string,
    owner: StepOwner,
    outcome: StepOutcome,
    signal: AbortSignal,
    tag: string,
  ): Promise<void> {
    if (outcome.kind === 'waiting_callback') {
      const marked = await this.stateMachine.markWaitingCallback(
        stepId,
        owner,
        outcome.externalRequestId,
      );
      if (!marked) {
        this.logger.warn(
          `${tag} step ${stepId} lost ownership before WAITING_CALLBACK`,
        );
        return;
      }
      try {
        await outcome.afterCommit(signal);
      } catch (error) {
        this.logger.error(
          `${tag} step ${stepId} external request ${outcome.externalRequestId} failed after WAITING_CALLBACK; callback timeout will recover: ${messageOf(error)}`,
        );
      }
      return;
    }
    if (outcome.kind === 'waiting_review') {
      const marked = await this.stateMachine.markWaitingReview(stepId, owner);
      if (!marked) {
        this.logger.warn(
          `${tag} step ${stepId} lost ownership before WAITING_REVIEW`,
        );
      }
      return;
    }
    const result = await this.stateMachine.complete(
      stepId,
      owner,
      outcome.output,
      outcome.costCents ?? 0,
    );
    if (!result) {
      this.logger.warn(`${tag} step ${stepId} lost ownership before COMPLETED`);
      return;
    }
    if (result.next) {
      await this.dispatcher.enqueueStep(result.next, result.next.priority);
    }
  }

  private async handleFailure(
    stepId: string,
    owner: StepOwner,
    error: unknown,
    job: StepJob,
    token: string | undefined,
    tag: string,
  ): Promise<void> {
    if (isRateLimited(error)) {
      const released = await this.stateMachine.releaseClaim(stepId, owner);
      if (!released) {
        this.logger.warn(
          `${tag} step ${stepId} lost ownership before 429 rewind`,
        );
      }
      const pauseMs = this.config.get('RATE_LIMIT_PAUSE_MS', { infer: true });
      await this.dispatcher.queueOf(this.stepName).rateLimit(pauseMs);
      this.logger.warn(
        `${tag} step ${stepId} got 429; ${this.stepName} queue rate-limited for ${pauseMs}ms`,
      );
      await this.defer(
        job,
        token,
        pauseMs,
        `${tag} 429 rewind for step ${stepId}`,
      );
    }
    const failureClass = classifyFailure(error);
    const message = messageOf(error);
    const decision = await this.stateMachine.fail(stepId, owner, {
      failureClass,
      error: message,
    });
    if (!decision) {
      this.logger.warn(
        `${tag} step ${stepId} lost ownership before failure was recorded (${failureClass}: ${message})`,
      );
      return;
    }
    if (decision.decision === 'retry') {
      this.logger.warn(
        `${tag} step failed (${failureClass}: ${message}); retry at ${decision.availableAt.toISOString()}`,
      );
      throw error;
    }
    this.logger.error(
      `${tag} step dead-lettered (${failureClass}: ${message})`,
    );
    throw new UnrecoverableError(message);
  }

  private async defer(
    job: StepJob,
    token: string | undefined,
    deferMs: number,
    what: string,
  ): Promise<never> {
    try {
      await job.moveToDelayed(Date.now() + deferMs, token);
    } catch (error) {
      this.logger.warn(`${what}: defer failed: ${messageOf(error)}`);
      throw new TransientError(`${what}: defer failed`, { cause: error });
    }
    throw new DelayedError();
  }

  private startHeartbeat(
    stepId: string,
    owner: StepOwner,
    tag: string,
  ): NodeJS.Timeout {
    return setInterval(
      () => {
        void this.stateMachine
          .heartbeat(stepId, owner.workerId, owner.attempt)
          .then(
            (alive) => {
              if (!alive) {
                this.logger.warn(
                  `${tag} heartbeat for step ${stepId} rejected: ownership lost`,
                );
              }
            },
            (error: unknown) =>
              this.logger.warn(
                `${tag} heartbeat for step ${stepId} failed: ${messageOf(error)}`,
              ),
          );
      },
      this.config.get('HEARTBEAT_MS', { infer: true }),
    );
  }
}
