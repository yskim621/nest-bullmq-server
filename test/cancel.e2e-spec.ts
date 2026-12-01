import { getQueueToken } from '@nestjs/bullmq';
import { INestApplication } from '@nestjs/common';
import { Queue } from 'bullmq';
import request from 'supertest';
import { StepName } from '../src/generated/prisma/enums.js';
import { PrismaService } from '../src/prisma/prisma.service.js';
import { QUEUE_NAMES } from '../src/queue/queue.constants.js';
import { createTestApp, obliterateQueues, truncateAll } from './helpers/db.js';
import { waitFor } from './helpers/wait-for.js';

const body = {
  sourceUrl: 'https://example.com/video.mp4',
  title: 'Cancel video',
  priority: 1,
  simulate: { analyze: 'hang' },
};

describe('Cancel while running (e2e, APP_ROLE=all; QUEUED cancel with Redis job removal is covered by jobs-api.e2e-spec "POST /jobs/:id/cancel" under APP_ROLE=api)', () => {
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

  const stepByName = (jobId: string, name: StepName) =>
    prisma.videoJobStep.findUniqueOrThrow({
      where: { jobId_name: { jobId, name } },
    });

  it('keeps ANALYZE CANCELLED after the hung attempt times out and never runs PLAN', async () => {
    const res = await request(app.getHttpServer())
      .post('/jobs')
      .set('Idempotency-Key', 'cancel-running')
      .send(body)
      .expect(202);
    const jobId: string = res.body.jobId;

    const running = await waitFor(async () => {
      const step = await stepByName(jobId, StepName.ANALYZE);
      return step.status === 'RUNNING' ? step : null;
    }, 10_000);
    expect(running.attempt).toBe(1);

    const cancelled = await request(app.getHttpServer())
      .post(`/jobs/${jobId}/cancel`)
      .expect(200);
    expect(cancelled.body.status).toBe('CANCELLED');
    expect(cancelled.body.currentStep).toBe('ANALYZE');
    expect(
      cancelled.body.steps.map((s: { name: string; status: string }) => [
        s.name,
        s.status,
      ]),
    ).toEqual([
      ['ANALYZE', 'CANCELLED'],
      ['PLAN', 'CANCELLED'],
      ['REVIEW', 'CANCELLED'],
      ['RENDER', 'CANCELLED'],
      ['PUBLISH', 'CANCELLED'],
      ['NOTIFY', 'CANCELLED'],
    ]);

    const analyzeJob = await waitFor(async () => {
      const job = await app
        .get<Queue>(getQueueToken(QUEUE_NAMES.ANALYZE))
        .getJob(`${running.id}_1`);
      if (!job) return null;
      return (await job.getState()) === 'completed' ? job : null;
    }, 5_000);
    expect(analyzeJob.attemptsMade).toBe(1);
    await new Promise((resolve) => setTimeout(resolve, 600));

    const analyze = await stepByName(jobId, StepName.ANALYZE);
    expect(analyze).toMatchObject({
      status: 'CANCELLED',
      attempt: 1,
      epoch: 1,
      claimedBy: null,
      claimedUntil: null,
    });
    expect(analyze.finishedAt).not.toBeNull();
    expect(await stepByName(jobId, StepName.PLAN)).toMatchObject({
      status: 'CANCELLED',
      attempt: 0,
    });
    const job = await prisma.videoJob.findUniqueOrThrow({
      where: { id: jobId },
    });
    expect(job.status).toBe('CANCELLED');
    expect(job.completedAt).toBeNull();
    await expect(
      prisma.stepAttempt.count({ where: { step: { jobId } } }),
    ).resolves.toBe(1);
    await expect(
      app
        .get<Queue>(getQueueToken(QUEUE_NAMES.PLAN))
        .getJobCountByTypes('waiting', 'prioritized', 'active', 'delayed'),
    ).resolves.toBe(0);
  });
});
