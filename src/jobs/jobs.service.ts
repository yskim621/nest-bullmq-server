import { Injectable } from '@nestjs/common';
import { DomainError } from '../common/errors/domain-error.js';
import {
  Prisma,
  StepAttempt,
  VideoJob,
  VideoJobStep,
} from '../generated/prisma/client.js';
import { JobStatus, StepStatus } from '../generated/prisma/enums.js';
import { StepDispatcher } from '../pipeline/step-dispatcher.js';
import { StepStateMachine } from '../pipeline/step-state-machine.js';
import { isUniqueViolation } from '../prisma/prisma-errors.js';
import { PrismaService } from '../prisma/prisma.service.js';
import {
  DeadLetterView,
  JobView,
  StepView,
  toDeadLetterView,
  toJobView,
  toStepView,
} from './job-view.js';
import { CreateJobDto, ReviewDecisionDto } from './jobs.schemas.js';

export type SubmitResult = { kind: 'created' | 'replayed'; job: JobView };

type JobWithSteps = VideoJob & { steps: VideoJobStep[] };

const STEPS_BY_SEQ = {
  steps: { orderBy: { seq: 'asc' } },
} satisfies Prisma.VideoJobInclude;

function jobNotFound(id: string): DomainError {
  return new DomainError('JOB_NOT_FOUND', `Job ${id} not found`);
}

function stepNotFound(id: string): DomainError {
  return new DomainError('STEP_NOT_FOUND', `Step ${id} not found`);
}

function notDeadLetter(id: string): DomainError {
  return new DomainError(
    'STEP_NOT_DEAD_LETTER',
    `Step ${id} is not a dead letter`,
  );
}

function notWaitingReview(id: string): DomainError {
  return new DomainError(
    'JOB_NOT_WAITING_REVIEW',
    `Job ${id} is not waiting for review`,
  );
}

@Injectable()
export class JobsService {
  constructor(
    private readonly prisma: PrismaService,
    private readonly stateMachine: StepStateMachine,
    private readonly dispatcher: StepDispatcher,
  ) {}

  async submit(
    idempotencyKey: string,
    body: CreateJobDto,
    fingerprint: string,
  ): Promise<SubmitResult> {
    const existing = await this.findByKey(idempotencyKey);
    if (existing) return this.replay(existing, fingerprint);

    let created: Awaited<ReturnType<StepStateMachine['createJob']>>;
    try {
      created = await this.stateMachine.createJob({
        idempotencyKey,
        requestFingerprint: fingerprint,
        tenantId: body.tenantId,
        reviewRequired: body.reviewRequired,
        sourceUrl: body.sourceUrl,
        title: body.title,
        options: body.options ?? null,
        callbackUrl: body.callbackUrl ?? null,
        priority: body.priority,
        simulate: body.simulate ?? null,
      });
    } catch (error) {
      if (!isUniqueViolation(error)) throw error;
      const raced = await this.findByKey(idempotencyKey);
      if (!raced) throw error;
      return this.replay(raced, fingerprint);
    }

    const { job, firstStep } = created;
    await this.dispatcher.enqueueStep(
      {
        id: firstStep.id,
        jobId: job.id,
        name: firstStep.name,
        epoch: firstStep.epoch,
      },
      job.priority,
    );
    const stored = await this.prisma.videoJob.findUniqueOrThrow({
      where: { id: job.id },
      include: STEPS_BY_SEQ,
    });
    return { kind: 'created', job: await this.withAttempts(stored) };
  }

  async get(id: string): Promise<JobView> {
    const job = await this.prisma.videoJob.findUnique({
      where: { id },
      include: STEPS_BY_SEQ,
    });
    if (!job) throw jobNotFound(id);
    return this.withAttempts(job);
  }

  async list(status?: JobStatus, limit = 50): Promise<JobView[]> {
    const jobs = await this.prisma.videoJob.findMany({
      where: status ? { status } : {},
      orderBy: { createdAt: 'desc' },
      take: limit,
      include: STEPS_BY_SEQ,
    });
    const attempts = await this.prisma.stepAttempt.findMany({
      where: { step: { jobId: { in: jobs.map((job) => job.id) } } },
      orderBy: { startedAt: 'desc' },
      include: { step: { select: { jobId: true } } },
    });
    const byJob = new Map<string, StepAttempt[]>();
    for (const attempt of attempts) {
      const bucket = byJob.get(attempt.step.jobId) ?? [];
      bucket.push(attempt);
      byJob.set(attempt.step.jobId, bucket);
    }
    return jobs.map((job) => toJobView(job, byJob.get(job.id) ?? []));
  }

  async cancel(id: string): Promise<JobView> {
    const { cancelled, removable } = await this.stateMachine.cancelJob(id);
    if (cancelled) {
      await Promise.all(
        removable.map((step) => this.dispatcher.removeStepJob(step)),
      );
    }
    const view = await this.get(id);
    if (!cancelled) {
      throw new DomainError(
        'JOB_ALREADY_TERMINAL',
        `Job ${id} is already in a terminal state`,
      );
    }
    return view;
  }

  async review(id: string, body: ReviewDecisionDto): Promise<JobView> {
    if (body.decision === 'reject') {
      const rejected = await this.stateMachine.rejectReview(
        id,
        body.note ?? null,
      );
      if (rejected === null) throw jobNotFound(id);
      if (rejected === 'not_waiting') throw notWaitingReview(id);
      return this.get(id);
    }
    const approved = await this.stateMachine.approveReview(id, {
      plan: body.plan ?? null,
      note: body.note ?? null,
    });
    if (approved === null) throw jobNotFound(id);
    if (approved === 'not_waiting') throw notWaitingReview(id);
    if (approved.next) {
      await this.dispatcher.enqueueStep(approved.next, approved.next.priority);
    }
    return this.get(id);
  }

  async listDeadLetters(): Promise<DeadLetterView[]> {
    const steps = await this.prisma.videoJobStep.findMany({
      where: {
        status: StepStatus.DEAD_LETTER,
        job: { status: { not: JobStatus.CANCELLED } },
      },
      orderBy: { updatedAt: 'desc' },
      include: { job: { select: { title: true } } },
    });
    return steps.map(toDeadLetterView);
  }

  async retryDeadLetter(stepId: string): Promise<StepView> {
    const step = await this.findStepJob(stepId);
    if (!step) throw stepNotFound(stepId);
    if (await this.stateMachine.isJobCancelled(step.jobId))
      throw notDeadLetter(stepId);
    const next = await this.stateMachine.retryDeadLetter(stepId);
    if (!next) throw notDeadLetter(stepId);
    const requeued = await this.prisma.videoJobStep.findUniqueOrThrow({
      where: { id: stepId },
    });
    await this.dispatcher.enqueueStep(next, next.priority);
    return toStepView(requeued);
  }

  async discardDeadLetter(stepId: string): Promise<JobView> {
    const step = await this.findStepJob(stepId);
    if (!step) throw stepNotFound(stepId);
    const discarded = await this.stateMachine.discardDeadLetter(stepId);
    if (!discarded) throw notDeadLetter(stepId);
    return this.get(step.jobId);
  }

  private findStepJob(stepId: string): Promise<{ jobId: string } | null> {
    return this.prisma.videoJobStep.findUnique({
      where: { id: stepId },
      select: { jobId: true },
    });
  }

  private findByKey(idempotencyKey: string): Promise<JobWithSteps | null> {
    return this.prisma.videoJob.findUnique({
      where: { idempotencyKey },
      include: STEPS_BY_SEQ,
    });
  }

  private async replay(
    job: JobWithSteps,
    fingerprint: string,
  ): Promise<SubmitResult> {
    if (job.requestFingerprint !== fingerprint) {
      throw new DomainError(
        'IDEMPOTENCY_KEY_REUSED',
        'Idempotency-Key was already used with a different request body',
      );
    }
    return { kind: 'replayed', job: await this.withAttempts(job) };
  }

  private async withAttempts(job: JobWithSteps): Promise<JobView> {
    const attempts = await this.prisma.stepAttempt.findMany({
      where: { step: { jobId: job.id } },
      orderBy: { startedAt: 'desc' },
    });
    return toJobView(job, attempts);
  }
}
