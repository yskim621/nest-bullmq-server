import { ConfigService } from '@nestjs/config';
import { Test } from '@nestjs/testing';
import { loadConfig } from '../config/env.js';
import { Prisma } from '../generated/prisma/client.js';
import { StepName } from '../generated/prisma/enums.js';
import { StepDispatcher } from '../pipeline/step-dispatcher.js';
import { NextStep, StepStateMachine } from '../pipeline/step-state-machine.js';
import { PrismaService } from '../prisma/prisma.service.js';
import type { RenderCallbackPayload } from '../providers/interfaces.js';
import { QUEUE_NAMES } from '../queue/queue.constants.js';
import { CallbackService } from './callbacks.service.js';

const REQUEST_ID = 'req-1';
const NOW = new Date('2026-01-01T00:00:00.000Z');

const cfg = loadConfig({
  DATABASE_URL: 'mysql://u:p@localhost:3306/db',
  ATTEMPTS_RENDER: '3',
});

const payload: RenderCallbackPayload = {
  providerRequestId: REQUEST_ID,
  status: 'succeeded',
  outputUrl: 'https://render.example/out.mp4',
};

const event = {
  id: 'evt-1',
  providerRequestId: REQUEST_ID,
  payload,
  receivedAt: NOW,
  appliedAt: null,
};

const next: NextStep = {
  id: 'step-publish',
  jobId: 'job-1',
  name: StepName.PUBLISH,
  epoch: 1,
  priority: 4,
};

function uniqueViolation(): Prisma.PrismaClientKnownRequestError {
  return new Prisma.PrismaClientKnownRequestError('duplicate', {
    code: 'P2002',
    clientVersion: 'test',
  });
}

async function build() {
  const callbackEvent = {
    create: vi.fn().mockResolvedValue(event),
    findUnique: vi.fn().mockResolvedValue(event),
    update: vi.fn().mockResolvedValue({ ...event, appliedAt: NOW }),
  };
  const renderQueue = {
    name: QUEUE_NAMES.RENDER,
    add: vi.fn().mockResolvedValue({ id: 'cb_req-1' }),
  };
  const sm = {
    applyCallback: vi
      .fn()
      .mockResolvedValue({ result: 'applied', next, jobCompleted: false }),
  };
  const dispatcher = {
    queueOf: vi.fn().mockReturnValue(renderQueue),
    enqueueStep: vi.fn().mockResolvedValue(undefined),
  };
  const moduleRef = await Test.createTestingModule({
    providers: [
      CallbackService,
      { provide: PrismaService, useValue: { callbackEvent } },
      { provide: StepStateMachine, useValue: sm },
      { provide: StepDispatcher, useValue: dispatcher },
      {
        provide: ConfigService,
        useValue: { get: (key: keyof typeof cfg) => cfg[key] },
      },
    ],
  }).compile();
  return {
    service: moduleRef.get(CallbackService),
    callbackEvent,
    renderQueue,
    sm,
    dispatcher,
  };
}

describe('CallbackService.receive', () => {
  it('records a new event and enqueues apply-callback on the render queue with the cb_ jobId', async () => {
    const { service, callbackEvent, renderQueue, dispatcher } = await build();

    await expect(service.receive(payload)).resolves.toEqual({
      accepted: true,
      duplicate: false,
    });

    expect(callbackEvent.create).toHaveBeenCalledWith({
      data: { providerRequestId: REQUEST_ID, payload },
    });
    expect(dispatcher.queueOf).toHaveBeenCalledWith(StepName.RENDER);
    expect(renderQueue.add).toHaveBeenCalledWith(
      'apply-callback',
      { providerRequestId: REQUEST_ID },
      { jobId: 'cb_req-1', attempts: 3, backoff: { type: 'custom' } },
    );
  });

  it('reports duplicate on a unique violation and does not enqueue again', async () => {
    const { service, callbackEvent, renderQueue } = await build();
    callbackEvent.create.mockRejectedValue(uniqueViolation());

    await expect(service.receive(payload)).resolves.toEqual({
      accepted: true,
      duplicate: true,
    });
    expect(renderQueue.add).not.toHaveBeenCalled();
  });

  it('rethrows non-unique database errors', async () => {
    const { service, callbackEvent, renderQueue } = await build();
    callbackEvent.create.mockRejectedValue(new Error('connection lost'));

    await expect(service.receive(payload)).rejects.toThrow('connection lost');
    expect(renderQueue.add).not.toHaveBeenCalled();
  });

  it('still accepts the callback when the queue add fails', async () => {
    const { service, renderQueue } = await build();
    renderQueue.add.mockRejectedValue(new Error('redis down'));

    await expect(service.receive(payload)).resolves.toEqual({
      accepted: true,
      duplicate: false,
    });
  });
});

describe('CallbackService.apply', () => {
  it('applies the stored payload, stamps applied_at and enqueues the next step', async () => {
    const { service, callbackEvent, sm, dispatcher } = await build();

    await expect(service.apply(REQUEST_ID)).resolves.toBe('applied');

    expect(callbackEvent.findUnique).toHaveBeenCalledWith({
      where: { providerRequestId: REQUEST_ID },
    });
    expect(sm.applyCallback).toHaveBeenCalledWith(REQUEST_ID, {
      status: 'succeeded',
      outputUrl: payload.outputUrl,
      error: undefined,
    });
    expect(callbackEvent.update).toHaveBeenCalledWith({
      where: { providerRequestId: REQUEST_ID },
      data: { appliedAt: expect.any(Date) },
    });
    expect(dispatcher.enqueueStep).toHaveBeenCalledWith(next, next.priority);
  });

  it('does not enqueue when the applied callback has no next step', async () => {
    const { service, callbackEvent, sm, dispatcher } = await build();
    callbackEvent.findUnique.mockResolvedValue({
      ...event,
      payload: {
        providerRequestId: REQUEST_ID,
        status: 'failed',
        error: 'boom',
      },
    });
    sm.applyCallback.mockResolvedValue({
      result: 'applied',
      next: null,
      jobCompleted: false,
    });

    await expect(service.apply(REQUEST_ID)).resolves.toBe('applied');

    expect(sm.applyCallback).toHaveBeenCalledWith(REQUEST_ID, {
      status: 'failed',
      outputUrl: undefined,
      error: 'boom',
    });
    expect(callbackEvent.update).toHaveBeenCalled();
    expect(dispatcher.enqueueStep).not.toHaveBeenCalled();
  });

  it('returns duplicate when the step is no longer waiting for a callback', async () => {
    const { service, callbackEvent, sm, dispatcher } = await build();
    sm.applyCallback.mockResolvedValue({ result: 'not_waiting' });

    await expect(service.apply(REQUEST_ID)).resolves.toBe('duplicate');
    expect(callbackEvent.update).not.toHaveBeenCalled();
    expect(dispatcher.enqueueStep).not.toHaveBeenCalled();
  });

  it('returns retry when no step carries the external request id', async () => {
    const { service, callbackEvent, sm } = await build();
    sm.applyCallback.mockResolvedValue({ result: 'not_found' });

    await expect(service.apply(REQUEST_ID)).resolves.toBe('retry');
    expect(callbackEvent.update).not.toHaveBeenCalled();
  });

  it('returns retry when the event row is missing without touching the state machine', async () => {
    const { service, callbackEvent, sm } = await build();
    callbackEvent.findUnique.mockResolvedValue(null);

    await expect(service.apply(REQUEST_ID)).resolves.toBe('retry');
    expect(sm.applyCallback).not.toHaveBeenCalled();
  });
});
