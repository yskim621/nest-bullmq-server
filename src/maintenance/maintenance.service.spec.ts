import { getQueueToken } from '@nestjs/bullmq';
import { ConfigService } from '@nestjs/config';
import { Test } from '@nestjs/testing';
import { loadConfig } from '../config/env.js';
import { StepName } from '../generated/prisma/enums.js';
import { StepDispatcher } from '../pipeline/step-dispatcher.js';
import { NextStep, StepStateMachine } from '../pipeline/step-state-machine.js';
import { PrismaService } from '../prisma/prisma.service.js';
import { RENDER_PROVIDER } from '../providers/interfaces.js';
import { QUEUE_NAMES } from '../queue/queue.constants.js';
import { MaintenanceService } from './maintenance.service.js';

const cfg = loadConfig({
  DATABASE_URL: 'mysql://u:p@localhost:3306/db',
  RECONCILE_INTERVAL_MS: '500',
  CALLBACK_TIMEOUT_MS: '700',
  RETENTION_DAYS: '3',
});

const next: NextStep = {
  id: 'step-publish',
  jobId: 'job-1',
  name: StepName.PUBLISH,
  epoch: 1,
  priority: 4,
};

async function build() {
  const prisma = {
    $queryRaw: vi.fn().mockResolvedValue([]),
    videoJob: { deleteMany: vi.fn().mockResolvedValue({ count: 0 }) },
  };
  const queue = { getJob: vi.fn().mockResolvedValue(undefined) };
  const dispatcher = {
    queueOf: vi.fn().mockReturnValue(queue),
    enqueueStep: vi.fn().mockResolvedValue(undefined),
  };
  const sm = {
    requeueStale: vi.fn(),
    requeueWaitingCallback: vi.fn(),
    applyCallback: vi.fn(),
  };
  const renderer = {
    getStatus: vi.fn().mockResolvedValue({ status: 'unknown' }),
  };
  const moduleRef = await Test.createTestingModule({
    providers: [
      MaintenanceService,
      { provide: PrismaService, useValue: prisma },
      { provide: StepStateMachine, useValue: sm },
      { provide: StepDispatcher, useValue: dispatcher },
      { provide: RENDER_PROVIDER, useValue: renderer },
      { provide: getQueueToken(QUEUE_NAMES.MAINTENANCE), useValue: {} },
      {
        provide: ConfigService,
        useValue: { get: (key: keyof typeof cfg) => cfg[key] },
      },
    ],
  }).compile();
  return {
    service: moduleRef.get(MaintenanceService),
    prisma,
    queue,
    dispatcher,
    sm,
    renderer,
  };
}

function rawValues(call: unknown[] | undefined): unknown[] {
  return call === undefined ? [] : call.slice(1);
}

describe('MaintenanceService.reconcileQueued', () => {
  it('re-adds only QUEUED rows whose step job is missing from Redis and returns that count', async () => {
    const { service, prisma, queue, dispatcher } = await build();
    prisma.$queryRaw.mockResolvedValue([
      {
        id: 'a',
        jobId: 'job-a',
        name: StepName.ANALYZE,
        epoch: 1,
        priority: 0,
      },
      { id: 'b', jobId: 'job-b', name: StepName.PLAN, epoch: 2, priority: 3 },
    ]);
    queue.getJob.mockImplementation((jobId: string) =>
      Promise.resolve(jobId === 'a_1' ? { id: jobId } : undefined),
    );

    await expect(service.reconcileQueued()).resolves.toBe(1);

    expect(queue.getJob).toHaveBeenCalledWith('a_1');
    expect(queue.getJob).toHaveBeenCalledWith('b_2');
    expect(dispatcher.enqueueStep).toHaveBeenCalledTimes(1);
    expect(dispatcher.enqueueStep).toHaveBeenCalledWith(
      expect.objectContaining({
        id: 'b',
        jobId: 'job-b',
        name: StepName.PLAN,
        epoch: 2,
      }),
      3,
    );
  });

  it('selects QUEUED rows older than twice the reconcile interval', async () => {
    const { service, prisma } = await build();

    await expect(service.reconcileQueued()).resolves.toBe(0);

    const values = rawValues(prisma.$queryRaw.mock.calls[0]);
    expect(values).toContain('QUEUED');
    expect(values).toContain(2 * 500 * 1000);
  });
});

describe('MaintenanceService.recoverStaleLeases', () => {
  it('requeues stale RUNNING rows, enqueues the new epoch and counts dead letters too', async () => {
    const { service, prisma, sm, dispatcher } = await build();
    prisma.$queryRaw.mockResolvedValue([
      { id: 's1', jobId: 'job-1' },
      { id: 's2', jobId: 'job-2' },
      { id: 's3', jobId: 'job-3' },
    ]);
    sm.requeueStale
      .mockResolvedValueOnce(next)
      .mockResolvedValueOnce('dead_letter')
      .mockResolvedValueOnce(null);

    await expect(service.recoverStaleLeases()).resolves.toBe(2);

    expect(sm.requeueStale.mock.calls.map((c) => c[0])).toEqual([
      's1',
      's2',
      's3',
    ]);
    expect(dispatcher.enqueueStep).toHaveBeenCalledTimes(1);
    expect(dispatcher.enqueueStep).toHaveBeenCalledWith(next, next.priority);
  });
});

describe('MaintenanceService.resolveCallbackTimeouts', () => {
  const row = { id: 'step-render', jobId: 'job-1', externalRequestId: 'req-9' };

  it('applies a succeeded callback with the provider output url and enqueues the next step', async () => {
    const { service, prisma, sm, renderer, dispatcher } = await build();
    prisma.$queryRaw.mockResolvedValue([row]);
    renderer.getStatus.mockResolvedValue({
      status: 'succeeded',
      outputUrl: 'https://render.example/req-9.mp4',
    });
    sm.applyCallback.mockResolvedValue({
      result: 'applied',
      next,
      jobCompleted: false,
    });

    await expect(service.resolveCallbackTimeouts()).resolves.toBe(1);

    expect(renderer.getStatus).toHaveBeenCalledWith('req-9');
    expect(sm.applyCallback).toHaveBeenCalledWith('req-9', {
      status: 'succeeded',
      outputUrl: 'https://render.example/req-9.mp4',
    });
    expect(sm.requeueWaitingCallback).not.toHaveBeenCalled();
    expect(dispatcher.enqueueStep).toHaveBeenCalledWith(next, next.priority);
  });

  it('applies a failed callback with the provider failure error and enqueues nothing', async () => {
    const { service, prisma, sm, renderer, dispatcher } = await build();
    prisma.$queryRaw.mockResolvedValue([row]);
    renderer.getStatus.mockResolvedValue({
      status: 'failed',
      error: 'provider reported failure',
    });
    sm.applyCallback.mockResolvedValue({
      result: 'applied',
      next: null,
      jobCompleted: false,
    });

    await expect(service.resolveCallbackTimeouts()).resolves.toBe(1);

    expect(sm.applyCallback).toHaveBeenCalledWith('req-9', {
      status: 'failed',
      error: 'provider reported failure',
    });
    expect(dispatcher.enqueueStep).not.toHaveBeenCalled();
  });

  it('requeues the waiting step when the provider status is unknown and enqueues the new epoch', async () => {
    const { service, prisma, sm, renderer, dispatcher } = await build();
    prisma.$queryRaw.mockResolvedValue([row]);
    renderer.getStatus.mockResolvedValue({ status: 'unknown' });
    const requeued: NextStep = {
      id: 'step-render',
      jobId: 'job-1',
      name: StepName.RENDER,
      epoch: 2,
      priority: 1,
    };
    sm.requeueWaitingCallback.mockResolvedValue(requeued);

    await expect(service.resolveCallbackTimeouts()).resolves.toBe(1);

    expect(sm.applyCallback).not.toHaveBeenCalled();
    expect(sm.requeueWaitingCallback).toHaveBeenCalledWith('step-render');
    expect(dispatcher.enqueueStep).toHaveBeenCalledWith(requeued, 1);
  });

  it('does not count a row whose callback was applied by someone else in the meantime', async () => {
    const { service, prisma, sm, renderer } = await build();
    prisma.$queryRaw.mockResolvedValue([row]);
    renderer.getStatus.mockResolvedValue({
      status: 'succeeded',
      outputUrl: 'https://render.example/req-9.mp4',
    });
    sm.applyCallback.mockResolvedValue({ result: 'not_waiting' });

    await expect(service.resolveCallbackTimeouts()).resolves.toBe(0);
  });

  it('selects WAITING_CALLBACK rows older than the callback timeout', async () => {
    const { service, prisma } = await build();

    await expect(service.resolveCallbackTimeouts()).resolves.toBe(0);

    const values = rawValues(prisma.$queryRaw.mock.calls[0]);
    expect(values).toContain('WAITING_CALLBACK');
    expect(values).toContain(700 * 1000);
  });
});

describe('MaintenanceService.purgeExpired', () => {
  it('deletes expired terminal jobs in batches of 1,000 and returns the total', async () => {
    const { service, prisma } = await build();
    const firstBatch = Array.from({ length: 1000 }, (_, i) => ({
      id: `j${i}`,
    }));
    prisma.$queryRaw
      .mockResolvedValueOnce(firstBatch)
      .mockResolvedValueOnce([{ id: 'last' }]);
    prisma.videoJob.deleteMany
      .mockResolvedValueOnce({ count: 1000 })
      .mockResolvedValueOnce({ count: 1 });

    await expect(service.purgeExpired()).resolves.toBe(1001);

    expect(prisma.$queryRaw).toHaveBeenCalledTimes(2);
    expect(rawValues(prisma.$queryRaw.mock.calls[0])).toContain(3);
    expect(prisma.videoJob.deleteMany).toHaveBeenNthCalledWith(1, {
      where: { id: { in: firstBatch.map((r) => r.id) } },
    });
    expect(prisma.videoJob.deleteMany).toHaveBeenNthCalledWith(2, {
      where: { id: { in: ['last'] } },
    });
  });

  it('returns 0 and deletes nothing when no job is expired', async () => {
    const { service, prisma } = await build();

    await expect(service.purgeExpired()).resolves.toBe(0);
    expect(prisma.videoJob.deleteMany).not.toHaveBeenCalled();
  });
});
