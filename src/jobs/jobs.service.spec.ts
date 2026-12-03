import { Test } from '@nestjs/testing';
import { StepName } from '../generated/prisma/enums.js';
import { StepDispatcher } from '../pipeline/step-dispatcher.js';
import { NextStep, StepStateMachine } from '../pipeline/step-state-machine.js';
import { PrismaService } from '../prisma/prisma.service.js';
import { JobsService } from './jobs.service.js';

const STEP_ID = 'step-plan';
const JOB_ID = 'job-1';
const NOW = new Date('2026-01-01T00:00:00.000Z');

const next: NextStep = {
  id: STEP_ID,
  jobId: JOB_ID,
  name: StepName.PLAN,
  epoch: 2,
  priority: 3,
};

const stepRow = {
  id: STEP_ID,
  jobId: JOB_ID,
  name: StepName.PLAN,
  seq: 2,
  status: 'QUEUED',
  attempt: 0,
  maxAttempts: 4,
  epoch: 2,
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
};

const jobRow = {
  id: JOB_ID,
  idempotencyKey: 'k',
  requestFingerprint: 'f',
  tenantId: 'default',
  reviewRequired: false,
  status: 'CANCELLED',
  currentStep: StepName.PLAN,
  priority: 3,
  sourceUrl: 'https://example.com/v.mp4',
  title: 'Video',
  options: null,
  callbackUrl: null,
  simulate: null,
  result: null,
  createdAt: NOW,
  updatedAt: NOW,
  completedAt: null,
  steps: [stepRow],
};

function deferred<T>() {
  let resolve: (value: T) => void = () => undefined;
  const promise = new Promise<T>((r) => {
    resolve = r;
  });
  return { promise, resolve };
}

async function build() {
  const videoJobStep = {
    findUnique: vi.fn().mockResolvedValue({ jobId: JOB_ID }),
    findUniqueOrThrow: vi.fn().mockResolvedValue(stepRow),
  };
  const videoJob = { findUnique: vi.fn().mockResolvedValue(jobRow) };
  const stepAttempt = { findMany: vi.fn().mockResolvedValue([]) };
  const sm = {
    isJobCancelled: vi.fn().mockResolvedValue(false),
    retryDeadLetter: vi.fn().mockResolvedValue(next),
    discardDeadLetter: vi.fn().mockResolvedValue(true),
    approveReview: vi.fn().mockResolvedValue({ next, jobCompleted: false }),
    rejectReview: vi.fn().mockResolvedValue(true),
  };
  const dispatcher = { enqueueStep: vi.fn().mockResolvedValue(undefined) };
  const moduleRef = await Test.createTestingModule({
    providers: [
      JobsService,
      {
        provide: PrismaService,
        useValue: { videoJobStep, videoJob, stepAttempt },
      },
      { provide: StepStateMachine, useValue: sm },
      { provide: StepDispatcher, useValue: dispatcher },
    ],
  }).compile();
  return {
    service: moduleRef.get(JobsService),
    videoJobStep,
    videoJob,
    sm,
    dispatcher,
  };
}

describe('JobsService.retryDeadLetter', () => {
  it('throws STEP_NOT_FOUND when the step row does not exist', async () => {
    const { service, videoJobStep, sm, dispatcher } = await build();
    videoJobStep.findUnique.mockResolvedValue(null);

    await expect(service.retryDeadLetter('missing')).rejects.toMatchObject({
      code: 'STEP_NOT_FOUND',
      status: 404,
    });
    expect(sm.retryDeadLetter).not.toHaveBeenCalled();
    expect(dispatcher.enqueueStep).not.toHaveBeenCalled();
  });

  it('throws STEP_NOT_DEAD_LETTER for a step of a CANCELLED job without touching the state machine', async () => {
    const { service, sm, dispatcher } = await build();
    sm.isJobCancelled.mockResolvedValue(true);

    await expect(service.retryDeadLetter(STEP_ID)).rejects.toMatchObject({
      code: 'STEP_NOT_DEAD_LETTER',
      status: 409,
    });
    expect(sm.isJobCancelled).toHaveBeenCalledWith(JOB_ID);
    expect(sm.retryDeadLetter).not.toHaveBeenCalled();
    expect(dispatcher.enqueueStep).not.toHaveBeenCalled();
  });

  it('throws STEP_NOT_DEAD_LETTER when the state machine refuses the transition', async () => {
    const { service, sm, dispatcher } = await build();
    sm.retryDeadLetter.mockResolvedValue(null);

    await expect(service.retryDeadLetter(STEP_ID)).rejects.toMatchObject({
      code: 'STEP_NOT_DEAD_LETTER',
    });
    expect(dispatcher.enqueueStep).not.toHaveBeenCalled();
  });

  it('re-reads the step right after the transition, then enqueues the new epoch', async () => {
    const { service, videoJobStep, sm, dispatcher } = await build();
    const transition = deferred<NextStep>();
    sm.retryDeadLetter.mockReturnValue(transition.promise);

    const pending = service.retryDeadLetter(STEP_ID);
    await new Promise((resolve) => setImmediate(resolve));
    expect(sm.retryDeadLetter).toHaveBeenCalledWith(STEP_ID);
    expect(dispatcher.enqueueStep).not.toHaveBeenCalled();

    transition.resolve(next);
    const view = await pending;

    expect(dispatcher.enqueueStep).toHaveBeenCalledWith(next, next.priority);
    expect(videoJobStep.findUniqueOrThrow).toHaveBeenCalledWith({
      where: { id: STEP_ID },
    });
    expect(
      videoJobStep.findUniqueOrThrow.mock.invocationCallOrder[0],
    ).toBeLessThan(dispatcher.enqueueStep.mock.invocationCallOrder[0]);
    expect(view).toEqual({
      id: STEP_ID,
      name: StepName.PLAN,
      status: 'QUEUED',
      attempt: 0,
      maxAttempts: 4,
      epoch: 2,
      failureClass: null,
      lastError: null,
      externalRequestId: null,
      startedAt: null,
      finishedAt: null,
    });
  });
});

describe('JobsService.discardDeadLetter', () => {
  it('throws STEP_NOT_FOUND when the step row does not exist', async () => {
    const { service, videoJobStep, sm } = await build();
    videoJobStep.findUnique.mockResolvedValue(null);

    await expect(service.discardDeadLetter('missing')).rejects.toMatchObject({
      code: 'STEP_NOT_FOUND',
    });
    expect(sm.discardDeadLetter).not.toHaveBeenCalled();
  });

  it('throws STEP_NOT_DEAD_LETTER when the state machine refuses the discard', async () => {
    const { service, sm, videoJob } = await build();
    sm.discardDeadLetter.mockResolvedValue(false);

    await expect(service.discardDeadLetter(STEP_ID)).rejects.toMatchObject({
      code: 'STEP_NOT_DEAD_LETTER',
    });
    expect(videoJob.findUnique).not.toHaveBeenCalled();
  });

  it('returns the job view after a successful discard', async () => {
    const { service, sm } = await build();

    const view = await service.discardDeadLetter(STEP_ID);

    expect(sm.discardDeadLetter).toHaveBeenCalledWith(STEP_ID);
    expect(view).toMatchObject({
      id: JOB_ID,
      status: 'CANCELLED',
      steps: [{ id: STEP_ID, name: StepName.PLAN }],
      attempts: { total: 0, lastOutcome: null },
    });
  });
});

describe('JobsService.review', () => {
  it('approve: enqueues the next step only after approveReview resolved, then returns the job view', async () => {
    const { service, sm, dispatcher, videoJob } = await build();
    const transition = deferred<{ next: NextStep; jobCompleted: boolean }>();
    sm.approveReview.mockReturnValue(transition.promise);

    const pending = service.review(JOB_ID, {
      decision: 'approve',
      plan: { scenes: 7 },
      note: 'looks good',
    });
    await new Promise((resolve) => setImmediate(resolve));
    expect(sm.approveReview).toHaveBeenCalledWith(JOB_ID, {
      plan: { scenes: 7 },
      note: 'looks good',
    });
    expect(dispatcher.enqueueStep).not.toHaveBeenCalled();

    transition.resolve({ next, jobCompleted: false });
    const view = await pending;

    expect(dispatcher.enqueueStep).toHaveBeenCalledWith(next, next.priority);
    expect(sm.approveReview.mock.invocationCallOrder[0]).toBeLessThan(
      dispatcher.enqueueStep.mock.invocationCallOrder[0],
    );
    expect(dispatcher.enqueueStep.mock.invocationCallOrder[0]).toBeLessThan(
      videoJob.findUnique.mock.invocationCallOrder[0],
    );
    expect(view).toMatchObject({ id: JOB_ID, steps: [{ id: STEP_ID }] });
    expect(sm.rejectReview).not.toHaveBeenCalled();
  });

  it('approve: passes null plan and note when the body omits them', async () => {
    const { service, sm } = await build();

    await service.review(JOB_ID, { decision: 'approve' });

    expect(sm.approveReview).toHaveBeenCalledWith(JOB_ID, {
      plan: null,
      note: null,
    });
  });

  it('approve: does not enqueue when there is no next step', async () => {
    const { service, sm, dispatcher } = await build();
    sm.approveReview.mockResolvedValue({ next: null, jobCompleted: true });

    const view = await service.review(JOB_ID, { decision: 'approve' });

    expect(dispatcher.enqueueStep).not.toHaveBeenCalled();
    expect(view).toMatchObject({ id: JOB_ID });
  });

  it('approve: throws JOB_NOT_WAITING_REVIEW without enqueueing when the state machine refuses', async () => {
    const { service, sm, dispatcher, videoJob } = await build();
    sm.approveReview.mockResolvedValue('not_waiting');

    await expect(
      service.review(JOB_ID, { decision: 'approve' }),
    ).rejects.toMatchObject({ code: 'JOB_NOT_WAITING_REVIEW', status: 409 });
    expect(dispatcher.enqueueStep).not.toHaveBeenCalled();
    expect(videoJob.findUnique).not.toHaveBeenCalled();
  });

  it('approve: throws JOB_NOT_FOUND when the job has no REVIEW step', async () => {
    const { service, sm, dispatcher } = await build();
    sm.approveReview.mockResolvedValue(null);

    await expect(
      service.review('missing', { decision: 'approve' }),
    ).rejects.toMatchObject({ code: 'JOB_NOT_FOUND', status: 404 });
    expect(dispatcher.enqueueStep).not.toHaveBeenCalled();
  });

  it('reject: records the rejection with the note and returns the job view without enqueueing', async () => {
    const { service, sm, dispatcher } = await build();

    const view = await service.review(JOB_ID, {
      decision: 'reject',
      note: 'redo',
    });

    expect(sm.rejectReview).toHaveBeenCalledWith(JOB_ID, 'redo');
    expect(sm.approveReview).not.toHaveBeenCalled();
    expect(dispatcher.enqueueStep).not.toHaveBeenCalled();
    expect(view).toMatchObject({ id: JOB_ID, status: 'CANCELLED' });
  });

  it('reject: maps not_waiting and null from the state machine to JOB_NOT_WAITING_REVIEW and JOB_NOT_FOUND', async () => {
    const { service, sm, videoJob } = await build();
    sm.rejectReview.mockResolvedValue('not_waiting');
    await expect(
      service.review(JOB_ID, { decision: 'reject' }),
    ).rejects.toMatchObject({ code: 'JOB_NOT_WAITING_REVIEW' });
    expect(sm.rejectReview).toHaveBeenCalledWith(JOB_ID, null);

    sm.rejectReview.mockResolvedValue(null);
    await expect(
      service.review('missing', { decision: 'reject' }),
    ).rejects.toMatchObject({ code: 'JOB_NOT_FOUND' });
    expect(videoJob.findUnique).not.toHaveBeenCalled();
  });
});
