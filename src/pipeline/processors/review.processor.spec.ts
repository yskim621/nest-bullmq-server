import { ConfigService } from '@nestjs/config';
import { Test } from '@nestjs/testing';
import { loadConfig } from '../../config/env.js';
import { VideoJob, VideoJobStep } from '../../generated/prisma/client.js';
import {
  JobStatus,
  StepName,
  StepStatus,
} from '../../generated/prisma/enums.js';
import { PrismaService } from '../../prisma/prisma.service.js';
import { StepDispatcher } from '../step-dispatcher.js';
import { StepContext } from '../step-processor.base.js';
import { StepProcessorDeps } from '../step-processor.deps.js';
import { StepStateMachine } from '../step-state-machine.js';
import { ReviewProcessor } from './review.processor.js';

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
  currentStep: StepName.REVIEW,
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
  id: 'step-review',
  jobId: job.id,
  name: StepName.REVIEW,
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

async function build(): Promise<ReviewProcessor> {
  const moduleRef = await Test.createTestingModule({
    providers: [
      ReviewProcessor,
      StepProcessorDeps,
      { provide: PrismaService, useValue: {} },
      { provide: StepStateMachine, useValue: {} },
      { provide: StepDispatcher, useValue: {} },
      {
        provide: ConfigService,
        useValue: { get: (key: keyof typeof cfg) => cfg[key] },
      },
    ],
  }).compile();
  return moduleRef.get(ReviewProcessor);
}

function ctxFor(reviewRequired: boolean): StepContext {
  return {
    job: { ...job, reviewRequired },
    step,
    attempt: 1,
    attemptsTotal: 1,
    simulate: null,
    signal: new AbortController().signal,
    correlationId: job.id,
  };
}

describe('ReviewProcessor.run', () => {
  it('completes as skipped when the job does not require review', async () => {
    const processor = await build();

    await expect(processor.run(ctxFor(false))).resolves.toEqual({
      kind: 'completed',
      output: { skipped: true },
    });
  });

  it('returns waiting_review when the job requires review', async () => {
    const processor = await build();

    await expect(processor.run(ctxFor(true))).resolves.toEqual({
      kind: 'waiting_review',
    });
  });
});
