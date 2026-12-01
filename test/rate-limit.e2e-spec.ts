import { getQueueToken } from '@nestjs/bullmq';
import { INestApplication } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Queue } from 'bullmq';
import request from 'supertest';
import { AppConfig } from '../src/config/env.js';
import { StepName } from '../src/generated/prisma/enums.js';
import { PrismaService } from '../src/prisma/prisma.service.js';
import { QUEUE_NAMES } from '../src/queue/queue.constants.js';
import { createTestApp, obliterateQueues, truncateAll } from './helpers/db.js';
import { waitFor } from './helpers/wait-for.js';

const body = {
  sourceUrl: 'https://example.com/video.mp4',
  title: 'Rate limited video',
  priority: 1,
};

describe('Rate limit 429 rewind (e2e, APP_ROLE=all, RATE_LIMIT_PAUSE_MS=300)', () => {
  let app: INestApplication;
  let prisma: PrismaService;

  beforeAll(async () => {
    app = await createTestApp({ APP_ROLE: 'all' });
    prisma = app.get(PrismaService);
  });

  beforeEach(async () => {
    await truncateAll(prisma);
    await obliterateQueues(app);
  });

  afterAll(async () => {
    await truncateAll(prisma);
    await obliterateQueues(app);
    await app.close();
  });

  const renderQueue = () => app.get<Queue>(getQueueToken(QUEUE_NAMES.RENDER));
  const renderLimiterMax = () =>
    app
      .get<ConfigService<AppConfig, true>>(ConfigService)
      .get('RATE_LIMIT_RENDER_MAX', { infer: true });
  const submit = async (key: string, simulate: object): Promise<string> => {
    const res = await request(app.getHttpServer())
      .post('/jobs')
      .set('Idempotency-Key', key)
      .send({ ...body, simulate })
      .expect(202);
    return res.body.jobId;
  };
  const waitForCompleted = (jobId: string) =>
    waitFor(async () => {
      const job = await prisma.videoJob.findUniqueOrThrow({
        where: { id: jobId },
      });
      return job.status === 'COMPLETED' ? job : null;
    }, 10_000);
  const renderStepWithAttempts = async (jobId: string) => {
    const step = await prisma.videoJobStep.findUniqueOrThrow({
      where: { jobId_name: { jobId, name: StepName.RENDER } },
    });
    const attempts = await prisma.stepAttempt.findMany({
      where: { stepId: step.id },
      orderBy: { attempt: 'asc' },
    });
    return { step, attempts };
  };

  it('render 429 once: pauses the render queue, rewinds the attempt and completes with attempt 1', async () => {
    const jobId = await submit('rl-1', { render: 'rate_limited' });

    const ttl = await waitFor(
      async () => {
        const value = await renderQueue().getRateLimitTtl(renderLimiterMax());
        return value > 0 ? value : null;
      },
      10_000,
      10,
    );
    expect(ttl).toBeLessThanOrEqual(300);

    await waitForCompleted(jobId);

    const { step, attempts } = await renderStepWithAttempts(jobId);
    expect(step).toMatchObject({ status: 'COMPLETED', attempt: 1, epoch: 1 });
    expect(attempts).toHaveLength(1);
    expect(attempts[0]).toMatchObject({ attempt: 1, outcome: 'COMPLETED' });
  });

  it('render 429 twice (rateLimitedTimes 2): still completes with attempt 1 and a single attempt row', async () => {
    const jobId = await submit('rl-2', {
      render: 'rate_limited',
      rateLimitedTimes: 2,
    });

    await waitForCompleted(jobId);

    const { step, attempts } = await renderStepWithAttempts(jobId);
    expect(step).toMatchObject({ status: 'COMPLETED', attempt: 1, epoch: 1 });
    expect(attempts).toHaveLength(1);
    expect(attempts[0]).toMatchObject({ attempt: 1, outcome: 'COMPLETED' });
    const renderJob = await renderQueue().getJob(`${step.id}_1`);
    expect(renderJob?.attemptsMade).toBe(1);
  });
});
