import { getQueueToken } from '@nestjs/bullmq';
import { INestApplication } from '@nestjs/common';
import { Queue } from 'bullmq';
import request from 'supertest';
import { StepName } from '../src/generated/prisma/enums.js';
import { buildCallbackJobId } from '../src/pipeline/job-id.js';
import { PrismaService } from '../src/prisma/prisma.service.js';
import { QUEUE_NAMES } from '../src/queue/queue.constants.js';
import { createTestApp, obliterateQueues, truncateAll } from './helpers/db.js';
import { waitFor } from './helpers/wait-for.js';

const body = {
  sourceUrl: 'https://example.com/video.mp4',
  title: 'Callback video',
  priority: 2,
  simulate: { renderCallback: 'never' },
};

describe('Render callbacks (e2e, APP_ROLE=all)', () => {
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
  const stepByName = (jobId: string, name: StepName) =>
    prisma.videoJobStep.findUniqueOrThrow({
      where: { jobId_name: { jobId, name } },
    });
  const stepsOf = (jobId: string) =>
    prisma.videoJobStep.findMany({ where: { jobId }, orderBy: { seq: 'asc' } });
  const jobOf = (jobId: string) =>
    prisma.videoJob.findUniqueOrThrow({ where: { id: jobId } });
  const postCallback = (payload: object) =>
    request(app.getHttpServer()).post('/callbacks/render').send(payload);

  async function parkInWaitingCallback(
    key: string,
  ): Promise<{ jobId: string; providerRequestId: string }> {
    const res = await request(app.getHttpServer())
      .post('/jobs')
      .set('Idempotency-Key', key)
      .send(body)
      .expect(202);
    const jobId: string = res.body.jobId;
    const render = await waitFor(async () => {
      const step = await stepByName(jobId, StepName.RENDER);
      return step.status === 'WAITING_CALLBACK' ? step : null;
    }, 10_000);
    if (render.externalRequestId === null) {
      throw new Error('RENDER parked without external_request_id');
    }
    return { jobId, providerRequestId: render.externalRequestId };
  }

  it('applies a succeeded callback: RENDER COMPLETED with outputUrl, job runs to COMPLETED, event marked applied', async () => {
    const { jobId, providerRequestId } = await parkInWaitingCallback('cb-ok');
    const outputUrl = `https://render.example/${providerRequestId}.mp4`;

    const res = await postCallback({
      providerRequestId,
      status: 'succeeded',
      outputUrl,
    }).expect(200);
    expect(res.body).toEqual({ accepted: true, duplicate: false });

    await waitFor(async () => {
      const job = await jobOf(jobId);
      return job.status === 'COMPLETED' ? job : null;
    }, 10_000);

    const render = await stepByName(jobId, StepName.RENDER);
    expect(render.status).toBe('COMPLETED');
    expect(render.output).toEqual({ outputUrl });
    expect(render.finishedAt).not.toBeNull();

    const event = await prisma.callbackEvent.findUniqueOrThrow({
      where: { providerRequestId },
    });
    expect(event.appliedAt).not.toBeNull();
    expect(event.payload).toEqual({
      providerRequestId,
      status: 'succeeded',
      outputUrl,
    });

    const applyJob = await renderQueue().getJob(
      buildCallbackJobId(providerRequestId),
    );
    await expect(applyJob?.getState()).resolves.toBe('completed');
  });

  it('treats a re-sent callback as a duplicate and leaves state untouched', async () => {
    const { jobId, providerRequestId } = await parkInWaitingCallback('cb-dup');
    const payload = {
      providerRequestId,
      status: 'succeeded',
      outputUrl: 'https://render.example/out.mp4',
    };
    await postCallback(payload).expect(200);
    await waitFor(async () => {
      const job = await jobOf(jobId);
      return job.status === 'COMPLETED' ? job : null;
    }, 10_000);
    const before = await stepsOf(jobId);
    const eventBefore = await prisma.callbackEvent.findUniqueOrThrow({
      where: { providerRequestId },
    });

    const res = await postCallback(payload).expect(200);
    expect(res.body).toEqual({ accepted: true, duplicate: true });

    await new Promise((resolve) => setTimeout(resolve, 300));
    await expect(stepsOf(jobId)).resolves.toEqual(before);
    await expect(prisma.callbackEvent.count()).resolves.toBe(1);
    const eventAfter = await prisma.callbackEvent.findUniqueOrThrow({
      where: { providerRequestId },
    });
    expect(eventAfter.appliedAt).toEqual(eventBefore.appliedAt);
  });

  it('dead-letters RENDER as PERMANENT on a failed callback and stops the pipeline', async () => {
    const { jobId, providerRequestId } = await parkInWaitingCallback('cb-fail');

    const res = await postCallback({
      providerRequestId,
      status: 'failed',
      error: 'provider rejected the plan',
    }).expect(200);
    expect(res.body).toEqual({ accepted: true, duplicate: false });

    const render = await waitFor(async () => {
      const step = await stepByName(jobId, StepName.RENDER);
      return step.status === 'DEAD_LETTER' ? step : null;
    }, 10_000);
    expect(render.failureClass).toBe('PERMANENT');
    expect(render.lastError).toBe('provider rejected the plan');

    const job = await jobOf(jobId);
    expect(job.status).toBe('DEAD_LETTER');
    expect(job.completedAt).toBeNull();
    const publish = await stepByName(jobId, StepName.PUBLISH);
    expect(publish.status).toBe('PENDING');
    await expect(prisma.platformPost.count()).resolves.toBe(0);

    const event = await prisma.callbackEvent.findUniqueOrThrow({
      where: { providerRequestId },
    });
    expect(event.appliedAt).not.toBeNull();
  });

  it('accepts a callback for an unknown providerRequestId, retries the apply job until it fails, and leaves steps untouched', async () => {
    const { jobId } = await parkInWaitingCallback('cb-unknown');
    const before = await stepsOf(jobId);
    const providerRequestId = 'no-such-request';

    const res = await postCallback({
      providerRequestId,
      status: 'succeeded',
      outputUrl: 'https://render.example/ghost.mp4',
    }).expect(200);
    expect(res.body).toEqual({ accepted: true, duplicate: false });

    const applyJob = await waitFor(async () => {
      const job = await renderQueue().getJob(
        buildCallbackJobId(providerRequestId),
      );
      if (!job) return null;
      return (await job.getState()) === 'failed' ? job : null;
    }, 10_000);
    expect(applyJob.attemptsMade).toBe(4);

    await expect(stepsOf(jobId)).resolves.toEqual(before);
    const event = await prisma.callbackEvent.findUniqueOrThrow({
      where: { providerRequestId },
    });
    expect(event.appliedAt).toBeNull();
  });

  it('rejects an invalid body with 400 and records nothing', async () => {
    await postCallback({ providerRequestId: 'x', status: 'done' }).expect(400);
    await postCallback({ status: 'succeeded' }).expect(400);
    await postCallback({
      providerRequestId: 'x',
      status: 'succeeded',
      outputUrl: 'not-a-url',
    }).expect(400);

    await expect(prisma.callbackEvent.count()).resolves.toBe(0);
    await expect(renderQueue().getJobCounts()).resolves.toMatchObject({
      waiting: 0,
      delayed: 0,
      failed: 0,
    });
  });
});
