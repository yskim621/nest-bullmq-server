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
  title: 'Retry video',
  priority: 1,
};

describe('Pipeline retry / dead-letter (e2e, APP_ROLE=all)', () => {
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
  const submit = async (key: string, simulate: object): Promise<string> => {
    const res = await request(app.getHttpServer())
      .post('/jobs')
      .set('Idempotency-Key', key)
      .send({ ...body, simulate })
      .expect(202);
    return res.body.jobId;
  };
  const stepByName = (jobId: string, name: StepName) =>
    prisma.videoJobStep.findUniqueOrThrow({
      where: { jobId_name: { jobId, name } },
    });
  const jobById = (jobId: string) =>
    prisma.videoJob.findUniqueOrThrow({ where: { id: jobId } });
  const outcomesOf = async (stepId: string) => {
    const attempts = await prisma.stepAttempt.findMany({
      where: { stepId },
      orderBy: { attempt: 'asc' },
    });
    return attempts.map((a) => a.outcome);
  };
  const waitForJobStatus = (jobId: string, status: string) =>
    waitFor(async () => {
      const job = await jobById(jobId);
      return job.status === status ? job : null;
    }, 10_000);

  it('analyze transient x2: retries twice, completes on the third attempt and moves on', async () => {
    const jobId = await submit('retry-1', {
      analyze: 'transient',
      transientFailures: 2,
      renderCallback: 'never',
    });

    const analyze = await waitFor(async () => {
      const step = await stepByName(jobId, StepName.ANALYZE);
      return step.status === 'COMPLETED' ? step : null;
    }, 10_000);

    expect(analyze.attempt).toBe(3);
    expect(analyze.epoch).toBe(1);
    await expect(outcomesOf(analyze.id)).resolves.toEqual([
      'TRANSIENT',
      'TRANSIENT',
      'COMPLETED',
    ]);
    const attempts = await prisma.stepAttempt.findMany({
      where: { stepId: analyze.id },
      orderBy: { attempt: 'asc' },
    });
    expect(attempts.map((a) => a.attempt)).toEqual([1, 2, 3]);
    expect(attempts.slice(0, 2).every((a) => a.error !== null)).toBe(true);

    const render = await waitFor(async () => {
      const step = await stepByName(jobId, StepName.RENDER);
      return step.status === 'WAITING_CALLBACK' ? step : null;
    }, 10_000);
    expect(render.attempt).toBe(1);
    expect((await stepByName(jobId, StepName.PLAN)).status).toBe('COMPLETED');

    const analyzeJob = await queue(QUEUE_NAMES.ANALYZE).getJob(
      `${analyze.id}_1`,
    );
    await expect(analyzeJob?.isCompleted()).resolves.toBe(true);
    expect(analyzeJob?.attemptsMade).toBe(3);
  });

  it('plan permanent: dead-letters the job on the first attempt and leaves RENDER pending', async () => {
    const jobId = await submit('retry-2', { plan: 'permanent' });

    const job = await waitForJobStatus(jobId, 'DEAD_LETTER');

    expect(job.currentStep).toBe('PLAN');
    expect(job.completedAt).toBeNull();
    const plan = await stepByName(jobId, StepName.PLAN);
    expect(plan).toMatchObject({
      status: 'DEAD_LETTER',
      attempt: 1,
      failureClass: 'PERMANENT',
    });
    expect(plan.lastError).toEqual(expect.any(String));
    await expect(outcomesOf(plan.id)).resolves.toEqual(['PERMANENT']);
    expect((await stepByName(jobId, StepName.ANALYZE)).status).toBe(
      'COMPLETED',
    );
    expect((await stepByName(jobId, StepName.RENDER)).status).toBe('PENDING');

    const planJob = await waitFor(async () => {
      const found = await queue(QUEUE_NAMES.PLAN).getJob(`${plan.id}_1`);
      return found && (await found.isFailed()) ? found : null;
    }, 5_000);
    expect(planJob.attemptsMade).toBe(1);
    expect(planJob.failedReason).toBe(plan.lastError);
    await expect(
      queue(QUEUE_NAMES.RENDER).getJobCountByTypes(
        'waiting',
        'prioritized',
        'active',
        'delayed',
      ),
    ).resolves.toBe(0);
  });

  it('analyze hang (STEP_TIMEOUT_MS=300): HANG three times then dead-letters', async () => {
    const jobId = await submit('retry-3', { analyze: 'hang' });

    await waitForJobStatus(jobId, 'DEAD_LETTER');

    const analyze = await stepByName(jobId, StepName.ANALYZE);
    expect(analyze).toMatchObject({
      status: 'DEAD_LETTER',
      attempt: 3,
      epoch: 1,
      failureClass: 'HANG',
    });
    await expect(outcomesOf(analyze.id)).resolves.toEqual([
      'HANG',
      'HANG',
      'HANG',
    ]);
    expect((await stepByName(jobId, StepName.PLAN)).status).toBe('PENDING');
  });

  it('analyze transient x10: exhausts the four attempts and dead-letters', async () => {
    const jobId = await submit('retry-4', {
      analyze: 'transient',
      transientFailures: 10,
    });

    await waitForJobStatus(jobId, 'DEAD_LETTER');

    const analyze = await stepByName(jobId, StepName.ANALYZE);
    expect(analyze).toMatchObject({
      status: 'DEAD_LETTER',
      attempt: 4,
      maxAttempts: 4,
      failureClass: 'TRANSIENT',
    });
    await expect(outcomesOf(analyze.id)).resolves.toEqual([
      'TRANSIENT',
      'TRANSIENT',
      'TRANSIENT',
      'TRANSIENT',
    ]);
    const analyzeJob = await waitFor(async () => {
      const found = await queue(QUEUE_NAMES.ANALYZE).getJob(`${analyze.id}_1`);
      return found && (await found.isFailed()) ? found : null;
    }, 5_000);
    expect(analyzeJob.attemptsMade).toBe(4);
  });
});
