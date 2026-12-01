import { Injectable } from '@nestjs/common';
import {
  Prisma,
  StepAttempt,
  VideoJob,
  VideoJobStep,
} from '../generated/prisma/client.js';
import { JobStatus } from '../generated/prisma/enums.js';
import { StepDispatcher } from '../pipeline/step-dispatcher.js';
import { StepStateMachine } from '../pipeline/step-state-machine.js';
import { PrismaService } from '../prisma/prisma.service.js';
import { JobView, toJobView } from './job-view.js';
import { CreateJobDto } from './jobs.schemas.js';

export type SubmitResult =
  { kind: 'created' | 'replayed'; job: JobView } | { kind: 'conflict' };

type JobWithSteps = VideoJob & { steps: VideoJobStep[] };

const STEPS_BY_SEQ = {
  steps: { orderBy: { seq: 'asc' } },
} satisfies Prisma.VideoJobInclude;
const UNIQUE_VIOLATION = 'P2002';

function isUniqueViolation(error: unknown): boolean {
  return (
    error instanceof Prisma.PrismaClientKnownRequestError &&
    error.code === UNIQUE_VIOLATION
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
      { id: firstStep.id, name: firstStep.name, epoch: firstStep.epoch },
      job.priority,
    );
    const stored = await this.prisma.videoJob.findUniqueOrThrow({
      where: { id: job.id },
      include: STEPS_BY_SEQ,
    });
    return { kind: 'created', job: await this.withAttempts(stored) };
  }

  async get(id: string): Promise<JobView | null> {
    const job = await this.prisma.videoJob.findUnique({
      where: { id },
      include: STEPS_BY_SEQ,
    });
    return job ? this.withAttempts(job) : null;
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

  async cancel(id: string): Promise<JobView | 'terminal' | null> {
    const { cancelled, removable } = await this.stateMachine.cancelJob(id);
    if (cancelled) {
      await Promise.all(
        removable.map((step) => this.dispatcher.removeStepJob(step)),
      );
    }
    const view = await this.get(id);
    if (!view) return null;
    return cancelled ? view : 'terminal';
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
    if (job.requestFingerprint !== fingerprint) return { kind: 'conflict' };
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
