import { getQueueToken } from '@nestjs/bullmq';
import { ConfigService } from '@nestjs/config';
import { Test } from '@nestjs/testing';
import { loadConfig } from '../config/env.js';
import { StepName } from '../generated/prisma/enums.js';
import { QUEUE_NAMES, STEP_QUEUES } from '../queue/queue.constants.js';
import { StepDispatcher } from './step-dispatcher.js';

const cfg = loadConfig({
  DATABASE_URL: 'mysql://u:p@localhost:3306/db',
  ATTEMPTS_RENDER: '7',
});

function mockQueue(name: string) {
  return {
    name,
    add: vi.fn().mockResolvedValue({ id: 'job' }),
    getJob: vi.fn().mockResolvedValue(undefined),
  };
}

async function buildDispatcher() {
  const queues = Object.fromEntries(
    STEP_QUEUES.map((name) => [name, mockQueue(name)]),
  );
  const moduleRef = await Test.createTestingModule({
    providers: [
      StepDispatcher,
      {
        provide: ConfigService,
        useValue: { get: (key: keyof typeof cfg) => cfg[key] },
      },
      ...STEP_QUEUES.map((name) => ({
        provide: getQueueToken(name),
        useValue: queues[name],
      })),
    ],
  }).compile();
  return { dispatcher: moduleRef.get(StepDispatcher), queues };
}

describe('StepDispatcher', () => {
  it('queueOf maps a step name to its queue', async () => {
    const { dispatcher } = await buildDispatcher();

    expect(dispatcher.queueOf(StepName.ANALYZE).name).toBe(QUEUE_NAMES.ANALYZE);
    expect(dispatcher.queueOf(StepName.NOTIFY).name).toBe(QUEUE_NAMES.NOTIFY);
  });

  it('enqueueStep adds a step job carrying stepId and jobId with priority, attempts and custom backoff', async () => {
    const { dispatcher, queues } = await buildDispatcher();

    await dispatcher.enqueueStep(
      { id: 'step-1', jobId: 'job-1', name: StepName.RENDER, epoch: 3 },
      5,
    );

    expect(queues[QUEUE_NAMES.RENDER].add).toHaveBeenCalledWith(
      'step',
      { stepId: 'step-1', jobId: 'job-1' },
      {
        jobId: 'step-1_3',
        priority: 5,
        attempts: 7,
        backoff: { type: 'custom' },
      },
    );
    expect(queues[QUEUE_NAMES.ANALYZE].add).not.toHaveBeenCalled();
  });

  it('enqueueCallbackApply adds an apply-callback job on the render queue with the cb_ jobId', async () => {
    const { dispatcher, queues } = await buildDispatcher();

    await dispatcher.enqueueCallbackApply('req-1');

    expect(queues[QUEUE_NAMES.RENDER].add).toHaveBeenCalledWith(
      'apply-callback',
      { providerRequestId: 'req-1' },
      { jobId: 'cb_req-1', attempts: 7, backoff: { type: 'custom' } },
    );
  });

  it('enqueueStep resolves when add rejects', async () => {
    const { dispatcher, queues } = await buildDispatcher();
    queues[QUEUE_NAMES.PLAN].add.mockRejectedValueOnce(new Error('redis down'));

    await expect(
      dispatcher.enqueueStep(
        { id: 'step-2', jobId: 'job-2', name: StepName.PLAN, epoch: 1 },
        1,
      ),
    ).resolves.toBeUndefined();
  });

  it('enqueueCallbackApply resolves when add rejects', async () => {
    const { dispatcher, queues } = await buildDispatcher();
    queues[QUEUE_NAMES.RENDER].add.mockRejectedValueOnce(
      new Error('redis down'),
    );

    await expect(
      dispatcher.enqueueCallbackApply('req-2'),
    ).resolves.toBeUndefined();
  });

  it('removeStepJob removes an existing job and returns true', async () => {
    const { dispatcher, queues } = await buildDispatcher();
    const remove = vi.fn().mockResolvedValue(undefined);
    queues[QUEUE_NAMES.PUBLISH].getJob.mockResolvedValueOnce({ remove });

    await expect(
      dispatcher.removeStepJob({
        id: 'step-3',
        jobId: 'job-3',
        name: StepName.PUBLISH,
        epoch: 2,
      }),
    ).resolves.toBe(true);
    expect(queues[QUEUE_NAMES.PUBLISH].getJob).toHaveBeenCalledWith('step-3_2');
    expect(remove).toHaveBeenCalled();
  });

  it('removeStepJob returns false when the job is missing', async () => {
    const { dispatcher } = await buildDispatcher();

    await expect(
      dispatcher.removeStepJob({
        id: 'step-4',
        jobId: 'job-4',
        name: StepName.NOTIFY,
        epoch: 1,
      }),
    ).resolves.toBe(false);
  });

  it('removeStepJob returns false when remove throws', async () => {
    const { dispatcher, queues } = await buildDispatcher();
    queues[QUEUE_NAMES.NOTIFY].getJob.mockResolvedValueOnce({
      remove: vi.fn().mockRejectedValue(new Error('locked')),
    });

    await expect(
      dispatcher.removeStepJob({
        id: 'step-5',
        jobId: 'job-5',
        name: StepName.NOTIFY,
        epoch: 1,
      }),
    ).resolves.toBe(false);
  });
});
