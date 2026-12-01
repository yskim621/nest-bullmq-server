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
  title: 'My video',
  priority: 3,
};

describe('Pipeline happy path (e2e, APP_ROLE=all)', () => {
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

  const queue = (name: string) => app.get<Queue>(getQueueToken(name));
  const post = (key: string, payload: object) =>
    request(app.getHttpServer())
      .post('/jobs')
      .set('Idempotency-Key', key)
      .send(payload);
  const stepByName = (jobId: string, name: StepName) =>
    prisma.videoJobStep.findUniqueOrThrow({
      where: { jobId_name: { jobId, name } },
    });

  it('registers the six step workers with the configured concurrency', async () => {
    const [analyze, plan, review, render, publish, notify] = await Promise.all([
      import('../src/pipeline/processors/analyze.processor.js'),
      import('../src/pipeline/processors/plan.processor.js'),
      import('../src/pipeline/processors/review.processor.js'),
      import('../src/pipeline/processors/render.processor.js'),
      import('../src/pipeline/processors/publish.processor.js'),
      import('../src/pipeline/processors/notify.processor.js'),
    ]);

    expect(app.get(analyze.AnalyzeProcessor).worker.opts.concurrency).toBe(2);
    expect(app.get(plan.PlanProcessor).worker.opts.concurrency).toBe(2);
    expect(app.get(review.ReviewProcessor).worker.opts.concurrency).toBe(4);
    expect(app.get(review.ReviewProcessor).worker.opts.limiter).toEqual({
      max: 50,
      duration: 1000,
    });
    expect(app.get(render.RenderProcessor).worker.opts.concurrency).toBe(8);
    expect(app.get(publish.PublishProcessor).worker.opts.concurrency).toBe(4);
    expect(app.get(notify.NotifyProcessor).worker.opts.concurrency).toBe(4);
  });

  it('runs all six steps to COMPLETED through the auto render callback', async () => {
    const res = await post('happy-1', {
      ...body,
      simulate: { renderCallback: 'auto' },
    }).expect(202);
    const jobId: string = res.body.jobId;

    const job = await waitFor(async () => {
      const row = await prisma.videoJob.findUniqueOrThrow({
        where: { id: jobId },
      });
      return row.status === 'COMPLETED' ? row : null;
    }, 10_000);
    expect(job.currentStep).toBeNull();
    expect(job.completedAt).not.toBeNull();

    const steps = await prisma.videoJobStep.findMany({
      where: { jobId },
      orderBy: { seq: 'asc' },
    });
    expect(steps.map((s) => [s.name, s.status, s.attempt])).toEqual([
      ['ANALYZE', 'COMPLETED', 1],
      ['PLAN', 'COMPLETED', 1],
      ['REVIEW', 'COMPLETED', 1],
      ['RENDER', 'COMPLETED', 1],
      ['PUBLISH', 'COMPLETED', 1],
      ['NOTIFY', 'COMPLETED', 1],
    ]);
    expect(steps[0].output).toEqual({
      transcript: 'stub transcript of My video',
      summary: 'stub summary',
    });
    expect(steps[1].output).toEqual({ scenes: expect.any(Number) });
    expect(steps[2].output).toEqual({ skipped: true });
    const render = steps[3];
    expect(render.externalRequestId).toEqual(expect.any(String));
    expect(render.output).toEqual({
      outputUrl: `https://render.stub/${render.externalRequestId}.mp4`,
    });
    expect(steps.every((s) => s.failureClass === null)).toBe(true);
    expect(steps.every((s) => s.finishedAt !== null)).toBe(true);

    const attempts = await prisma.stepAttempt.findMany({
      where: { step: { jobId } },
      orderBy: { startedAt: 'asc' },
    });
    expect(attempts).toHaveLength(6);
    expect(attempts.every((a) => a.outcome === 'COMPLETED')).toBe(true);
    expect(attempts.every((a) => a.finishedAt !== null)).toBe(true);
    expect(new Set(attempts.map((a) => a.workerId)).size).toBe(1);

    await expect(prisma.platformPost.count({ where: { jobId } })).resolves.toBe(
      1,
    );
    const events = await prisma.callbackEvent.findMany();
    expect(events).toHaveLength(1);
    expect(events[0].providerRequestId).toBe(render.externalRequestId);
    expect(events[0].appliedAt).not.toBeNull();

    const renderJob = await queue(QUEUE_NAMES.RENDER).getJob(`${render.id}_1`);
    await expect(renderJob?.isCompleted()).resolves.toBe(true);
    const applyJob = await queue(QUEUE_NAMES.RENDER).getJob(
      `cb_${render.externalRequestId}`,
    );
    await expect(applyJob?.isCompleted()).resolves.toBe(true);

    const view = await request(app.getHttpServer())
      .get(`/jobs/${jobId}`)
      .expect(200);
    expect(view.body).toMatchObject({
      status: 'COMPLETED',
      tenantId: 'default',
      reviewRequired: false,
    });
    expect(view.body.steps.map((s: { name: string }) => s.name)).toEqual([
      'ANALYZE',
      'PLAN',
      'REVIEW',
      'RENDER',
      'PUBLISH',
      'NOTIFY',
    ]);
  });

  it('does not run a job that was cancelled before its step job was picked up', async () => {
    await queue(QUEUE_NAMES.ANALYZE).pause();
    const res = await post('happy-cancel', body).expect(202);
    const jobId: string = res.body.jobId;
    await request(app.getHttpServer())
      .post(`/jobs/${jobId}/cancel`)
      .expect(200);
    await queue(QUEUE_NAMES.ANALYZE).resume();

    await new Promise((resolve) => setTimeout(resolve, 500));

    const analyze = await stepByName(jobId, StepName.ANALYZE);
    expect(analyze.status).toBe('CANCELLED');
    expect(analyze.attempt).toBe(0);
    await expect(prisma.stepAttempt.count()).resolves.toBe(0);
  });
});
