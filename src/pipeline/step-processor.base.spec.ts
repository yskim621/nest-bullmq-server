import { Injectable } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Test } from '@nestjs/testing';
import { DelayedError, UnrecoverableError } from 'bullmq';
import { loadConfig } from '../config/env.js';
import { VideoJob, VideoJobStep } from '../generated/prisma/client.js';
import {
  FailureClass,
  JobStatus,
  StepName,
  StepStatus,
} from '../generated/prisma/enums.js';
import { PrismaService } from '../prisma/prisma.service.js';
import { STEP_COST_CENTS } from '../providers/costs.js';
import { HangError, TransientError } from './errors.js';
import { StepDispatcher } from './step-dispatcher.js';
import {
  StepContext,
  StepJob,
  StepOutcome,
  StepProcessorBase,
} from './step-processor.base.js';
import { StepProcessorDeps } from './step-processor.deps.js';
import { NextStep, StepStateMachine } from './step-state-machine.js';

const WORKER_ID = 'worker-test';
const STEP_ID = 'step-1';
const JOB_ID = 'job-1';
const NOW = new Date('2026-01-01T00:00:00.000Z');

const cfg = loadConfig({
  DATABASE_URL: 'mysql://u:p@localhost:3306/db',
  WORKER_ID,
  HEARTBEAT_MS: '5',
  STEP_TIMEOUT_MS: '30',
  RATE_LIMIT_PAUSE_MS: '300',
});

const job: VideoJob = {
  id: JOB_ID,
  idempotencyKey: 'key',
  requestFingerprint: 'f'.repeat(64),
  tenantId: 'default',
  reviewRequired: false,
  status: JobStatus.QUEUED,
  currentStep: StepName.ANALYZE,
  priority: 7,
  sourceUrl: 'https://example.com/video.mp4',
  title: 'My video',
  options: null,
  callbackUrl: null,
  simulate: {
    analyze: 'transient',
    transientFailures: 1,
    rateLimitedTimes: 1,
    renderCallback: 'auto',
    renderStatus: 'unknown',
  },
  result: null,
  createdAt: NOW,
  updatedAt: NOW,
  completedAt: null,
};

const stepRow = (overrides: Partial<VideoJobStep> = {}): VideoJobStep => ({
  id: STEP_ID,
  jobId: JOB_ID,
  name: StepName.ANALYZE,
  seq: 1,
  status: StepStatus.QUEUED,
  attempt: 0,
  maxAttempts: 4,
  epoch: 1,
  claimedBy: null,
  claimedUntil: null,
  availableAt: NOW,
  failureClass: null,
  lastError: null,
  externalRequestId: null,
  output: null,
  startedAt: null,
  finishedAt: null,
  createdAt: NOW,
  updatedAt: NOW,
  ...overrides,
});

const claimedStep = stepRow({
  status: StepStatus.RUNNING,
  attempt: 2,
  claimedBy: WORKER_ID,
});
const owner = { workerId: WORKER_ID, attempt: 2 };
const next: NextStep = {
  id: 'step-2',
  jobId: JOB_ID,
  name: StepName.PLAN,
  epoch: 1,
  priority: 7,
};

@Injectable()
class TestProcessor extends StepProcessorBase {
  readonly stepName = StepName.ANALYZE;
  runImpl = vi.fn<(ctx: StepContext) => Promise<StepOutcome>>();

  run(ctx: StepContext): Promise<StepOutcome> {
    return this.runImpl(ctx);
  }
}

const stepJob = (jobId = `${STEP_ID}_1`, name = 'step'): StepJob => ({
  name,
  data: { stepId: STEP_ID, jobId: JOB_ID },
  opts: { jobId },
  moveToDelayed: vi.fn().mockResolvedValue(undefined),
});

async function build(
  row: (VideoJobStep & { job: VideoJob }) | null = { ...stepRow(), job },
) {
  const findUnique = vi.fn().mockResolvedValue(row);
  const sm = {
    claim: vi.fn().mockResolvedValue({
      claimed: true,
      step: claimedStep,
      attemptsTotal: 3,
    }),
    heartbeat: vi.fn().mockResolvedValue(true),
    isJobCancelled: vi.fn().mockResolvedValue(false),
    complete: vi.fn().mockResolvedValue({ next: null, jobCompleted: true }),
    fail: vi.fn().mockResolvedValue({ decision: 'retry', availableAt: NOW }),
    markWaitingCallback: vi.fn().mockResolvedValue(true),
    markWaitingReview: vi.fn().mockResolvedValue(true),
    countActiveForTenant: vi.fn().mockResolvedValue(0),
    releaseClaim: vi.fn().mockResolvedValue(true),
  };
  const queue = { rateLimit: vi.fn().mockResolvedValue(undefined) };
  const dispatcher = {
    enqueueStep: vi.fn().mockResolvedValue(undefined),
    queueOf: vi.fn().mockReturnValue(queue),
  };
  const moduleRef = await Test.createTestingModule({
    providers: [
      TestProcessor,
      StepProcessorDeps,
      { provide: PrismaService, useValue: { videoJobStep: { findUnique } } },
      { provide: StepStateMachine, useValue: sm },
      { provide: StepDispatcher, useValue: dispatcher },
      {
        provide: ConfigService,
        useValue: { get: (key: keyof typeof cfg) => cfg[key] },
      },
    ],
  }).compile();
  const processor = moduleRef.get(TestProcessor);
  processor.runImpl.mockResolvedValue({
    kind: 'completed',
    output: { ok: true },
  });
  return { processor, findUnique, sm, dispatcher, queue };
}

describe('StepProcessorBase.processStep', () => {
  it('rejects unknown job names with UnrecoverableError without touching the state machine', async () => {
    const { processor, sm, findUnique } = await build();

    await expect(
      processor.processStep(stepJob(`${STEP_ID}_1`, 'other')),
    ).rejects.toBeInstanceOf(UnrecoverableError);
    expect(findUnique).not.toHaveBeenCalled();
    expect(sm.claim).not.toHaveBeenCalled();
  });

  it('is a no-op when the step row is missing', async () => {
    const { processor, sm } = await build(null);

    await expect(processor.processStep(stepJob())).resolves.toBeUndefined();
    expect(sm.claim).not.toHaveBeenCalled();
    expect(processor.runImpl).not.toHaveBeenCalled();
  });

  it('is a no-op when the jobId epoch differs from the row epoch', async () => {
    const { processor, sm } = await build({ ...stepRow({ epoch: 2 }), job });

    await expect(
      processor.processStep(stepJob(`${STEP_ID}_1`)),
    ).resolves.toBeUndefined();
    expect(sm.claim).not.toHaveBeenCalled();
    expect(processor.runImpl).not.toHaveBeenCalled();
  });

  it('claims with the row id, epoch and WORKER_ID and returns without running when the claim fails', async () => {
    const { processor, sm } = await build();
    sm.claim.mockResolvedValue({ claimed: false, reason: 'not_claimable' });

    await expect(processor.processStep(stepJob())).resolves.toBeUndefined();
    expect(sm.claim).toHaveBeenCalledWith(STEP_ID, 1, WORKER_ID);
    expect(processor.runImpl).not.toHaveBeenCalled();
    expect(sm.complete).not.toHaveBeenCalled();
    expect(sm.fail).not.toHaveBeenCalled();
  });

  it('returns without running, completing or failing when the job was cancelled after the claim', async () => {
    const { processor, sm } = await build();
    sm.isJobCancelled.mockResolvedValue(true);

    await expect(processor.processStep(stepJob())).resolves.toBeUndefined();
    expect(sm.isJobCancelled).toHaveBeenCalledWith(JOB_ID);
    expect(processor.runImpl).not.toHaveBeenCalled();
    expect(sm.complete).not.toHaveBeenCalled();
    expect(sm.fail).not.toHaveBeenCalled();
  });

  it('passes job, claimed step, attempt, attemptsTotal, parsed simulate and an AbortSignal to run', async () => {
    const { processor } = await build();

    await processor.processStep(stepJob());

    expect(processor.runImpl).toHaveBeenCalledTimes(1);
    const ctx = processor.runImpl.mock.calls[0][0];
    expect(ctx.job).toEqual(job);
    expect(ctx.step).toEqual(claimedStep);
    expect(ctx.attempt).toBe(2);
    expect(ctx.attemptsTotal).toBe(3);
    expect(ctx.simulate).toEqual(job.simulate);
    expect(ctx.signal).toBeInstanceOf(AbortSignal);
  });

  it('completes with the owner and output, then enqueues the next step only after complete resolved', async () => {
    const { processor, sm, dispatcher } = await build();
    const order: string[] = [];
    sm.complete.mockImplementation(async () => {
      await new Promise((resolve) => setTimeout(resolve, 10));
      order.push('complete');
      return { next, jobCompleted: false };
    });
    dispatcher.enqueueStep.mockImplementation(async () => {
      order.push('enqueue');
    });

    await processor.processStep(stepJob());

    expect(sm.complete).toHaveBeenCalledWith(
      STEP_ID,
      owner,
      { ok: true },
      STEP_COST_CENTS.ANALYZE,
    );
    expect(dispatcher.enqueueStep).toHaveBeenCalledWith(next, 7);
    expect(order).toEqual(['complete', 'enqueue']);
    expect(sm.fail).not.toHaveBeenCalled();
  });

  it('passes the outcome costCents through to complete', async () => {
    const { processor, sm } = await build();
    processor.runImpl.mockResolvedValue({
      kind: 'completed',
      output: { ok: true },
      costCents: 9,
    });

    await processor.processStep(stepJob());

    expect(sm.complete).toHaveBeenCalledWith(STEP_ID, owner, { ok: true }, 9);
  });

  it('does not enqueue anything when the job is completed (no next step)', async () => {
    const { processor, dispatcher } = await build();

    await processor.processStep(stepJob());

    expect(dispatcher.enqueueStep).not.toHaveBeenCalled();
  });

  it('returns normally without enqueueing when complete reports lost ownership (null)', async () => {
    const { processor, sm, dispatcher } = await build();
    sm.complete.mockResolvedValue(null);

    await expect(processor.processStep(stepJob())).resolves.toBeUndefined();
    expect(dispatcher.enqueueStep).not.toHaveBeenCalled();
  });

  it('marks waiting_callback with the external request id', async () => {
    const { processor, sm, dispatcher } = await build();
    processor.runImpl.mockResolvedValue({
      kind: 'waiting_callback',
      externalRequestId: 'req-9',
      afterCommit: vi.fn().mockResolvedValue(undefined),
    });

    await processor.processStep(stepJob());

    expect(sm.markWaitingCallback).toHaveBeenCalledWith(
      STEP_ID,
      owner,
      'req-9',
    );
    expect(sm.complete).not.toHaveBeenCalled();
    expect(dispatcher.enqueueStep).not.toHaveBeenCalled();
  });

  it('waiting_callback: calls afterCommit with the run signal only after markWaitingCallback resolved', async () => {
    const { processor, sm } = await build();
    const afterCommit = vi
      .fn<(signal: AbortSignal) => Promise<void>>()
      .mockResolvedValue(undefined);
    processor.runImpl.mockResolvedValue({
      kind: 'waiting_callback',
      externalRequestId: 'req-9',
      afterCommit,
    });

    await processor.processStep(stepJob());

    expect(afterCommit).toHaveBeenCalledTimes(1);
    expect(afterCommit.mock.calls[0][0]).toBe(
      processor.runImpl.mock.calls[0][0].signal,
    );
    expect(sm.markWaitingCallback.mock.invocationCallOrder[0]).toBeLessThan(
      afterCommit.mock.invocationCallOrder[0],
    );
  });

  it('waiting_callback: does not call afterCommit when markWaitingCallback reports lost ownership', async () => {
    const { processor, sm } = await build();
    sm.markWaitingCallback.mockResolvedValue(false);
    const afterCommit = vi.fn().mockResolvedValue(undefined);
    processor.runImpl.mockResolvedValue({
      kind: 'waiting_callback',
      externalRequestId: 'req-9',
      afterCommit,
    });

    await expect(processor.processStep(stepJob())).resolves.toBeUndefined();
    expect(afterCommit).not.toHaveBeenCalled();
    expect(sm.fail).not.toHaveBeenCalled();
  });

  it('waiting_callback: resolves without calling fail when afterCommit rejects', async () => {
    const { processor, sm } = await build();
    processor.runImpl.mockResolvedValue({
      kind: 'waiting_callback',
      externalRequestId: 'req-9',
      afterCommit: vi.fn().mockRejectedValue(new Error('provider down')),
    });

    await expect(processor.processStep(stepJob())).resolves.toBeUndefined();
    expect(sm.markWaitingCallback).toHaveBeenCalledTimes(1);
    expect(sm.fail).not.toHaveBeenCalled();
  });

  it('waiting_review: marks the step with the owner and neither completes nor enqueues', async () => {
    const { processor, sm, dispatcher } = await build();
    processor.runImpl.mockResolvedValue({ kind: 'waiting_review' });

    await expect(processor.processStep(stepJob())).resolves.toBeUndefined();

    expect(sm.markWaitingReview).toHaveBeenCalledWith(STEP_ID, owner);
    expect(sm.complete).not.toHaveBeenCalled();
    expect(sm.markWaitingCallback).not.toHaveBeenCalled();
    expect(dispatcher.enqueueStep).not.toHaveBeenCalled();
    expect(sm.fail).not.toHaveBeenCalled();
  });

  it('waiting_review: resolves without fail() when markWaitingReview reports lost ownership', async () => {
    const { processor, sm } = await build();
    sm.markWaitingReview.mockResolvedValue(false);
    processor.runImpl.mockResolvedValue({ kind: 'waiting_review' });

    await expect(processor.processStep(stepJob())).resolves.toBeUndefined();
    expect(sm.fail).not.toHaveBeenCalled();
  });

  it('on failure with retry: records the classified failure and rethrows the original error', async () => {
    const { processor, sm } = await build();
    const boom = new TransientError('upstream 503');
    processor.runImpl.mockRejectedValue(boom);

    await expect(processor.processStep(stepJob())).rejects.toBe(boom);
    expect(sm.fail).toHaveBeenCalledWith(STEP_ID, owner, {
      failureClass: FailureClass.TRANSIENT,
      error: 'upstream 503',
    });
  });

  it('on failure with dead_letter: throws UnrecoverableError carrying the message', async () => {
    const { processor, sm } = await build();
    processor.runImpl.mockRejectedValue(new Error('bad input'));
    sm.fail.mockResolvedValue({ decision: 'dead_letter' });

    const rejection = processor.processStep(stepJob());
    await expect(rejection).rejects.toBeInstanceOf(UnrecoverableError);
    await expect(rejection).rejects.toThrow('bad input');
  });

  it('on failure when fail reports lost ownership (null): resolves without throwing', async () => {
    const { processor, sm } = await build();
    processor.runImpl.mockRejectedValue(new Error('late'));
    sm.fail.mockResolvedValue(null);

    await expect(processor.processStep(stepJob())).resolves.toBeUndefined();
  });

  it('treats a run that outlives STEP_TIMEOUT_MS as HANG and rethrows HangError on retry', async () => {
    const { processor, sm } = await build();
    processor.runImpl.mockImplementation(
      () => new Promise<StepOutcome>(() => undefined),
    );

    await expect(processor.processStep(stepJob())).rejects.toBeInstanceOf(
      HangError,
    );
    expect(sm.fail).toHaveBeenCalledWith(STEP_ID, owner, {
      failureClass: FailureClass.HANG,
      error: expect.stringContaining('30'),
    });
    expect(sm.complete).not.toHaveBeenCalled();
  });

  it('heartbeats with the owner every HEARTBEAT_MS while running and stops afterwards', async () => {
    const { processor, sm } = await build();
    processor.runImpl.mockImplementation(async () => {
      await new Promise((resolve) => setTimeout(resolve, 20));
      return { kind: 'completed', output: {} };
    });

    await processor.processStep(stepJob());

    expect(sm.heartbeat).toHaveBeenCalledWith(STEP_ID, WORKER_ID, 2);
    const beats = sm.heartbeat.mock.calls.length;
    expect(beats).toBeGreaterThanOrEqual(2);
    await new Promise((resolve) => setTimeout(resolve, 30));
    expect(sm.heartbeat).toHaveBeenCalledTimes(beats);
  });

  it("counts the tenant's other running steps and proceeds to claim while below TENANT_MAX_ACTIVE", async () => {
    const { processor, sm } = await build();
    sm.countActiveForTenant.mockResolvedValue(1);

    await processor.processStep(stepJob(), 'tok');

    expect(sm.countActiveForTenant).toHaveBeenCalledWith('default', JOB_ID);
    expect(sm.claim).toHaveBeenCalledTimes(1);
    expect(sm.countActiveForTenant.mock.invocationCallOrder[0]).toBeLessThan(
      sm.claim.mock.invocationCallOrder[0],
    );
  });

  it('tenant gate: defers the job by TENANT_DEFER_MS with the worker token and throws DelayedError without claiming', async () => {
    const { processor, sm } = await build();
    sm.countActiveForTenant.mockResolvedValue(2);
    const job = stepJob();
    const before = Date.now();

    await expect(processor.processStep(job, 'tok')).rejects.toBeInstanceOf(
      DelayedError,
    );

    expect(job.moveToDelayed).toHaveBeenCalledTimes(1);
    const [timestamp, token] = vi.mocked(job.moveToDelayed).mock.calls[0];
    expect(timestamp).toBeGreaterThanOrEqual(before + 1000);
    expect(timestamp).toBeLessThanOrEqual(Date.now() + 1000);
    expect(token).toBe('tok');
    expect(sm.claim).not.toHaveBeenCalled();
    expect(processor.runImpl).not.toHaveBeenCalled();
    expect(sm.fail).not.toHaveBeenCalled();
  });

  it('tenant gate: throws TransientError when moveToDelayed fails, still without claiming', async () => {
    const { processor, sm } = await build();
    sm.countActiveForTenant.mockResolvedValue(2);
    const job = stepJob();
    vi.mocked(job.moveToDelayed).mockRejectedValue(new Error('lock lost'));

    await expect(processor.processStep(job)).rejects.toBeInstanceOf(
      TransientError,
    );
    expect(sm.claim).not.toHaveBeenCalled();
  });

  it('429 (status): releases the claim, rate-limits the step queue for RATE_LIMIT_PAUSE_MS, delays the job by the same pause with the token (in that order) and throws DelayedError without fail()', async () => {
    const { processor, sm, dispatcher, queue } = await build();
    processor.runImpl.mockRejectedValue(
      Object.assign(new Error('too many requests'), { status: 429 }),
    );
    const job = stepJob();
    const before = Date.now();

    await expect(processor.processStep(job, 'tok')).rejects.toBeInstanceOf(
      DelayedError,
    );

    expect(sm.releaseClaim).toHaveBeenCalledWith(STEP_ID, owner);
    expect(dispatcher.queueOf).toHaveBeenCalledWith(StepName.ANALYZE);
    expect(queue.rateLimit).toHaveBeenCalledWith(300);
    const moveToDelayed = vi.mocked(job.moveToDelayed);
    expect(moveToDelayed).toHaveBeenCalledTimes(1);
    const [timestamp, token] = moveToDelayed.mock.calls[0];
    expect(timestamp).toBeGreaterThanOrEqual(before + 300);
    expect(timestamp).toBeLessThanOrEqual(Date.now() + 300);
    expect(token).toBe('tok');
    expect(sm.releaseClaim.mock.invocationCallOrder[0]).toBeLessThan(
      queue.rateLimit.mock.invocationCallOrder[0],
    );
    expect(queue.rateLimit.mock.invocationCallOrder[0]).toBeLessThan(
      moveToDelayed.mock.invocationCallOrder[0],
    );
    expect(sm.fail).not.toHaveBeenCalled();
    expect(sm.complete).not.toHaveBeenCalled();
  });

  it('429 (statusCode): is treated the same as status', async () => {
    const { processor, sm, queue } = await build();
    processor.runImpl.mockRejectedValue(
      Object.assign(new Error('slow down'), { statusCode: 429 }),
    );

    await expect(processor.processStep(stepJob())).rejects.toBeInstanceOf(
      DelayedError,
    );
    expect(sm.releaseClaim).toHaveBeenCalledTimes(1);
    expect(queue.rateLimit).toHaveBeenCalledWith(300);
    expect(sm.fail).not.toHaveBeenCalled();
  });

  it('429 when releaseClaim reports lost ownership: still rate-limits, delays and throws DelayedError', async () => {
    const { processor, sm, queue } = await build();
    sm.releaseClaim.mockResolvedValue(false);
    processor.runImpl.mockRejectedValue(
      Object.assign(new Error('too many requests'), { status: 429 }),
    );
    const job = stepJob();

    await expect(processor.processStep(job)).rejects.toBeInstanceOf(
      DelayedError,
    );
    expect(queue.rateLimit).toHaveBeenCalledWith(300);
    expect(job.moveToDelayed).toHaveBeenCalledTimes(1);
    expect(sm.fail).not.toHaveBeenCalled();
  });

  it('429 when moveToDelayed fails: throws TransientError after rate-limiting, without fail()', async () => {
    const { processor, sm, queue } = await build();
    processor.runImpl.mockRejectedValue(
      Object.assign(new Error('too many requests'), { status: 429 }),
    );
    const job = stepJob();
    vi.mocked(job.moveToDelayed).mockRejectedValue(new Error('lock lost'));

    await expect(processor.processStep(job)).rejects.toBeInstanceOf(
      TransientError,
    );
    expect(queue.rateLimit).toHaveBeenCalledWith(300);
    expect(sm.fail).not.toHaveBeenCalled();
  });

  it('non-429 http errors still go through fail()', async () => {
    const { processor, sm, queue } = await build();
    processor.runImpl.mockRejectedValue(
      Object.assign(new Error('upstream'), { status: 503 }),
    );

    await expect(processor.processStep(stepJob())).rejects.toThrow('upstream');
    expect(sm.releaseClaim).not.toHaveBeenCalled();
    expect(queue.rateLimit).not.toHaveBeenCalled();
    expect(sm.fail).toHaveBeenCalledTimes(1);
  });
});
