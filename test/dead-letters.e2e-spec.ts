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
  title: 'DLQ video',
  priority: 2,
};

describe('Dead letters API (e2e, APP_ROLE=all)', () => {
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

  const http = () => request(app.getHttpServer());
  const queue = (name: string) => app.get<Queue>(getQueueToken(name));
  const stepByName = (jobId: string, name: StepName) =>
    prisma.videoJobStep.findUniqueOrThrow({
      where: { jobId_name: { jobId, name } },
    });
  const jobById = (jobId: string) =>
    prisma.videoJob.findUniqueOrThrow({ where: { id: jobId } });
  const outcomesOf = async (stepId: string) => {
    const attempts = await prisma.stepAttempt.findMany({
      where: { stepId },
      orderBy: [{ epoch: 'asc' }, { attempt: 'asc' }],
    });
    return attempts.map((a) => a.outcome);
  };

  async function submitUntilDeadLetter(
    key: string,
    simulate: object,
  ): Promise<string> {
    const res = await http()
      .post('/jobs')
      .set('Idempotency-Key', key)
      .send({ ...body, simulate })
      .expect(202);
    const jobId: string = res.body.jobId;
    await waitFor(async () => {
      const job = await jobById(jobId);
      return job.status === 'DEAD_LETTER' ? job : null;
    }, 10_000);
    return jobId;
  }

  it('lists the dead-lettered PLAN step, retries it into epoch 2 and runs the job to COMPLETED', async () => {
    const jobId = await submitUntilDeadLetter('dlq-retry', {
      plan: 'transient',
      transientFailures: 5,
      renderCallback: 'never',
    });
    const plan = await stepByName(jobId, StepName.PLAN);
    expect(plan).toMatchObject({
      status: 'DEAD_LETTER',
      attempt: 4,
      epoch: 1,
      failureClass: 'TRANSIENT',
    });

    const list = await http().get('/dead-letters').expect(200);
    expect(list.body).toEqual([
      {
        stepId: plan.id,
        jobId,
        stepName: 'PLAN',
        attempt: 4,
        epoch: 1,
        failureClass: 'TRANSIENT',
        lastError: plan.lastError,
        title: 'DLQ video',
        updatedAt: plan.updatedAt.toISOString(),
      },
    ]);

    await queue(QUEUE_NAMES.PLAN).pause();
    const retried = await http()
      .post(`/dead-letters/${plan.id}/retry`)
      .expect(200);
    expect(retried.body).toMatchObject({
      id: plan.id,
      name: 'PLAN',
      status: 'QUEUED',
      attempt: 0,
      epoch: 2,
      failureClass: null,
      lastError: null,
      finishedAt: null,
    });
    const requeued = await queue(QUEUE_NAMES.PLAN).getJob(`${plan.id}_2`);
    expect(requeued?.data).toEqual({ stepId: plan.id, jobId });
    expect(requeued?.opts.priority).toBe(2);
    expect((await jobById(jobId)).status).toBe('QUEUED');
    await expect(
      http().get('/dead-letters').expect(200),
    ).resolves.toMatchObject({
      body: [],
    });
    await queue(QUEUE_NAMES.PLAN).resume();

    const render = await waitFor(async () => {
      const step = await stepByName(jobId, StepName.RENDER);
      return step.status === 'WAITING_CALLBACK' ? step : null;
    }, 10_000);
    const planAfter = await stepByName(jobId, StepName.PLAN);
    expect(planAfter).toMatchObject({
      status: 'COMPLETED',
      epoch: 2,
      attempt: 2,
      failureClass: null,
      lastError: null,
    });
    await expect(outcomesOf(plan.id)).resolves.toEqual([
      'TRANSIENT',
      'TRANSIENT',
      'TRANSIENT',
      'TRANSIENT',
      'TRANSIENT',
      'COMPLETED',
    ]);

    if (render.externalRequestId === null) {
      throw new Error('RENDER parked without external_request_id');
    }
    await http()
      .post('/callbacks/render')
      .send({
        providerRequestId: render.externalRequestId,
        status: 'succeeded',
        outputUrl: 'https://render.example/out.mp4',
      })
      .expect(200);
    const job = await waitFor(async () => {
      const row = await jobById(jobId);
      return row.status === 'COMPLETED' ? row : null;
    }, 10_000);
    expect(job.completedAt).not.toBeNull();
  });

  it('rejects retry and discard with 409 for a step that is not dead-lettered and 404 for an unknown step', async () => {
    const jobId = await submitUntilDeadLetter('dlq-409', { plan: 'permanent' });
    const analyze = await stepByName(jobId, StepName.ANALYZE);
    expect(analyze.status).toBe('COMPLETED');

    await http().post(`/dead-letters/${analyze.id}/retry`).expect(409);
    await http().post(`/dead-letters/${analyze.id}/discard`).expect(409);
    await http().post('/dead-letters/does-not-exist/retry').expect(404);
    await http().post('/dead-letters/does-not-exist/discard').expect(404);

    expect((await stepByName(jobId, StepName.ANALYZE)).status).toBe(
      'COMPLETED',
    );
    expect((await jobById(jobId)).status).toBe('DEAD_LETTER');
  });

  it('discards a dead letter by cancelling the job and its remaining steps, then refuses a retry with 409', async () => {
    const jobId = await submitUntilDeadLetter('dlq-discard', {
      plan: 'permanent',
    });
    const plan = await stepByName(jobId, StepName.PLAN);
    expect(plan.status).toBe('DEAD_LETTER');

    const res = await http()
      .post(`/dead-letters/${plan.id}/discard`)
      .expect(200);
    expect(res.body).toMatchObject({ id: jobId, status: 'CANCELLED' });
    expect(
      res.body.steps.map((s: { name: string; status: string }) => [
        s.name,
        s.status,
      ]),
    ).toEqual([
      ['ANALYZE', 'COMPLETED'],
      ['PLAN', 'DEAD_LETTER'],
      ['REVIEW', 'CANCELLED'],
      ['RENDER', 'CANCELLED'],
      ['PUBLISH', 'CANCELLED'],
      ['NOTIFY', 'CANCELLED'],
    ]);
    expect((await jobById(jobId)).status).toBe('CANCELLED');

    await http().post(`/dead-letters/${plan.id}/retry`).expect(409);
    expect(await stepByName(jobId, StepName.PLAN)).toMatchObject({
      status: 'DEAD_LETTER',
      epoch: 1,
    });
    expect((await jobById(jobId)).status).toBe('CANCELLED');
    await expect(
      queue(QUEUE_NAMES.PLAN).getJob(`${plan.id}_2`),
    ).resolves.toBeUndefined();
    await expect(
      http().get('/dead-letters').expect(200),
    ).resolves.toMatchObject({ body: [] });
  });
});
