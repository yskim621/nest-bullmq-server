import { ConfigService } from '@nestjs/config';
import { Test } from '@nestjs/testing';
import { UnrecoverableError } from 'bullmq';
import { CallbackService } from '../../callbacks/callbacks.service.js';
import { loadConfig } from '../../config/env.js';
import { PrismaService } from '../../prisma/prisma.service.js';
import { RENDER_PROVIDER } from '../../providers/interfaces.js';
import { TransientError } from '../errors.js';
import { StepDispatcher } from '../step-dispatcher.js';
import { StepStateMachine } from '../step-state-machine.js';
import { VideoJob, VideoJobStep } from '../../generated/prisma/client.js';
import {
  JobStatus,
  StepName,
  StepStatus,
} from '../../generated/prisma/enums.js';
import { StepContext } from '../step-processor.base.js';
import { RenderJob, RenderProcessor } from './render.processor.js';

vi.hoisted(() => {
  process.env.DATABASE_URL ??= 'mysql://u:p@localhost:3306/db';
});

const cfg = loadConfig({ DATABASE_URL: 'mysql://u:p@localhost:3306/db' });
const NOW = new Date('2026-01-01T00:00:00.000Z');
const job: VideoJob = {
  id: 'job-1',
  idempotencyKey: 'key',
  requestFingerprint: 'f'.repeat(64),
  tenantId: 'default',
  reviewRequired: false,
  status: JobStatus.RUNNING,
  currentStep: StepName.RENDER,
  priority: 5,
  sourceUrl: 'https://example.com/video.mp4',
  title: 'My video',
  options: null,
  callbackUrl: null,
  simulate: null,
  result: null,
  createdAt: NOW,
  updatedAt: NOW,
  completedAt: null,
};
const step: VideoJobStep = {
  id: 'step-render',
  jobId: job.id,
  name: StepName.RENDER,
  seq: 3,
  status: StepStatus.RUNNING,
  attempt: 1,
  maxAttempts: 4,
  epoch: 1,
  claimedBy: 'worker',
  claimedUntil: NOW,
  availableAt: NOW,
  failureClass: null,
  lastError: null,
  externalRequestId: null,
  output: null,
  startedAt: NOW,
  finishedAt: null,
  createdAt: NOW,
  updatedAt: NOW,
};

function jobOf(
  name: string,
  data: RenderJob['data'],
  jobId = `${name}-id`,
): RenderJob {
  return {
    name,
    data,
    opts: { jobId },
    moveToDelayed: vi.fn().mockResolvedValue(undefined),
  };
}

async function build() {
  const callbacks = { apply: vi.fn().mockResolvedValue('applied') };
  const findUnique = vi.fn().mockResolvedValue(null);
  const submit = vi.fn().mockResolvedValue(undefined);
  const moduleRef = await Test.createTestingModule({
    providers: [
      RenderProcessor,
      { provide: PrismaService, useValue: { videoJobStep: { findUnique } } },
      {
        provide: StepStateMachine,
        useValue: { claim: vi.fn(), countActiveForTenant: vi.fn() },
      },
      { provide: StepDispatcher, useValue: { enqueueStep: vi.fn() } },
      {
        provide: ConfigService,
        useValue: { get: (key: keyof typeof cfg) => cfg[key] },
      },
      { provide: RENDER_PROVIDER, useValue: { submit } },
      { provide: CallbackService, useValue: callbacks },
    ],
  }).compile();
  return {
    processor: moduleRef.get(RenderProcessor),
    callbacks,
    findUnique,
    submit,
  };
}

describe('RenderProcessor.run', () => {
  it('returns waiting_callback with a generated requestId and defers submit to afterCommit', async () => {
    const { processor, findUnique, submit } = await build();
    findUnique.mockResolvedValue({ output: { scenes: 3 } });
    const signal = new AbortController().signal;
    const ctx: StepContext = {
      job: { ...job, simulate: null },
      step,
      attempt: 1,
      attemptsTotal: 3,
      simulate: null,
      signal,
    };

    const outcome = await processor.run(ctx);

    expect(outcome.kind).toBe('waiting_callback');
    if (outcome.kind !== 'waiting_callback') return;
    expect(outcome.externalRequestId).toMatch(
      /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/,
    );
    expect(submit).not.toHaveBeenCalled();

    await outcome.afterCommit(signal);

    expect(submit).toHaveBeenCalledWith(
      {
        requestId: outcome.externalRequestId,
        jobId: job.id,
        plan: { scenes: 3 },
        simulate: null,
      },
      signal,
    );
  });
});

describe('RenderProcessor.process apply-callback branch', () => {
  it('applies the callback and resolves when the service reports applied', async () => {
    const { processor, callbacks, findUnique } = await build();

    await expect(
      processor.process(
        jobOf('apply-callback', { providerRequestId: 'req-1' }),
      ),
    ).resolves.toBeUndefined();
    expect(callbacks.apply).toHaveBeenCalledWith('req-1');
    expect(findUnique).not.toHaveBeenCalled();
  });

  it('resolves without error when the service reports duplicate', async () => {
    const { processor, callbacks } = await build();
    callbacks.apply.mockResolvedValue('duplicate');

    await expect(
      processor.process(
        jobOf('apply-callback', { providerRequestId: 'req-1' }),
      ),
    ).resolves.toBeUndefined();
  });

  it('throws TransientError so BullMQ retries when the service reports retry', async () => {
    const { processor, callbacks } = await build();
    callbacks.apply.mockResolvedValue('retry');

    await expect(
      processor.process(
        jobOf('apply-callback', { providerRequestId: 'req-1' }),
      ),
    ).rejects.toBeInstanceOf(TransientError);
  });

  it('rejects an apply-callback job without providerRequestId as unrecoverable', async () => {
    const { processor, callbacks } = await build();

    await expect(
      processor.process(jobOf('apply-callback', { stepId: 'step-1' })),
    ).rejects.toBeInstanceOf(UnrecoverableError);
    expect(callbacks.apply).not.toHaveBeenCalled();
  });

  it('routes step jobs to the step pipeline instead of the callback service', async () => {
    const { processor, callbacks, findUnique } = await build();

    await expect(
      processor.process(jobOf('step', { stepId: 'step-1' }, 'step-1_1')),
    ).resolves.toBeUndefined();
    expect(findUnique).toHaveBeenCalledWith({
      where: { id: 'step-1' },
      include: { job: true },
    });
    expect(callbacks.apply).not.toHaveBeenCalled();
  });
});
