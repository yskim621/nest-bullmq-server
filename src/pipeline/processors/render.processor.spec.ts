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
import { RenderJob, RenderProcessor } from './render.processor.js';

vi.hoisted(() => {
  process.env.DATABASE_URL ??= 'mysql://u:p@localhost:3306/db';
});

const cfg = loadConfig({ DATABASE_URL: 'mysql://u:p@localhost:3306/db' });

function jobOf(
  name: string,
  data: RenderJob['data'],
  jobId = `${name}-id`,
): RenderJob {
  return { name, data, opts: { jobId } };
}

async function build() {
  const callbacks = { apply: vi.fn().mockResolvedValue('applied') };
  const findUnique = vi.fn().mockResolvedValue(null);
  const moduleRef = await Test.createTestingModule({
    providers: [
      RenderProcessor,
      { provide: PrismaService, useValue: { videoJobStep: { findUnique } } },
      { provide: StepStateMachine, useValue: { claim: vi.fn() } },
      { provide: StepDispatcher, useValue: { enqueueStep: vi.fn() } },
      {
        provide: ConfigService,
        useValue: { get: (key: keyof typeof cfg) => cfg[key] },
      },
      { provide: RENDER_PROVIDER, useValue: { submit: vi.fn() } },
      { provide: CallbackService, useValue: callbacks },
    ],
  }).compile();
  return { processor: moduleRef.get(RenderProcessor), callbacks, findUnique };
}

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
