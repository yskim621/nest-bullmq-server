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
  it('returns null when the step row does not exist', async () => {
    const { service, videoJobStep, sm, dispatcher } = await build();
    videoJobStep.findUnique.mockResolvedValue(null);

    await expect(service.retryDeadLetter('missing')).resolves.toBeNull();
    expect(sm.retryDeadLetter).not.toHaveBeenCalled();
    expect(dispatcher.enqueueStep).not.toHaveBeenCalled();
  });

  it("returns 'not_dead_letter' for a step of a CANCELLED job without touching the state machine", async () => {
    const { service, sm, dispatcher } = await build();
    sm.isJobCancelled.mockResolvedValue(true);

    await expect(service.retryDeadLetter(STEP_ID)).resolves.toBe(
      'not_dead_letter',
    );
    expect(sm.isJobCancelled).toHaveBeenCalledWith(JOB_ID);
    expect(sm.retryDeadLetter).not.toHaveBeenCalled();
    expect(dispatcher.enqueueStep).not.toHaveBeenCalled();
  });

  it("returns 'not_dead_letter' when the state machine refuses the transition", async () => {
    const { service, sm, dispatcher } = await build();
    sm.retryDeadLetter.mockResolvedValue(null);

    await expect(service.retryDeadLetter(STEP_ID)).resolves.toBe(
      'not_dead_letter',
    );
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
  it('returns null when the step row does not exist', async () => {
    const { service, videoJobStep, sm } = await build();
    videoJobStep.findUnique.mockResolvedValue(null);

    await expect(service.discardDeadLetter('missing')).resolves.toBeNull();
    expect(sm.discardDeadLetter).not.toHaveBeenCalled();
  });

  it("returns 'not_dead_letter' when the state machine refuses the discard", async () => {
    const { service, sm, videoJob } = await build();
    sm.discardDeadLetter.mockResolvedValue(false);

    await expect(service.discardDeadLetter(STEP_ID)).resolves.toBe(
      'not_dead_letter',
    );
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
