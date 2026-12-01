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
  title: 'Review video',
  priority: 2,
  reviewRequired: true,
  simulate: { renderCallback: 'auto' },
};

type StepSummary = { name: string; status: string };
const summarize = (steps: StepSummary[]) =>
  steps.map((s) => [s.name, s.status]);

describe('Human-in-the-loop review (e2e, APP_ROLE=all)', () => {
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
  const reviewQueue = () => app.get<Queue>(getQueueToken(QUEUE_NAMES.REVIEW));
  const stepByName = (jobId: string, name: StepName) =>
    prisma.videoJobStep.findUniqueOrThrow({
      where: { jobId_name: { jobId, name } },
    });
  const jobById = (jobId: string) =>
    prisma.videoJob.findUniqueOrThrow({ where: { id: jobId } });

  async function submit(key: string, payload: object = body): Promise<string> {
    const res = await http()
      .post('/jobs')
      .set('Idempotency-Key', key)
      .send(payload)
      .expect(202);
    return res.body.jobId;
  }

  async function parkInWaitingReview(key: string): Promise<string> {
    const jobId = await submit(key);
    await waitFor(async () => {
      const job = await jobById(jobId);
      return job.status === 'WAITING_REVIEW' ? job : null;
    }, 10_000);
    return jobId;
  }

  it('parks the job in WAITING_REVIEW, then approve with a revised plan rewrites PLAN output and runs the job to COMPLETED', async () => {
    const jobId = await parkInWaitingReview('review-approve');

    const review = await stepByName(jobId, StepName.REVIEW);
    expect(review).toMatchObject({
      status: 'WAITING_REVIEW',
      attempt: 1,
      claimedBy: null,
      claimedUntil: null,
      finishedAt: null,
    });
    expect((await stepByName(jobId, StepName.RENDER)).status).toBe('PENDING');
    expect((await stepByName(jobId, StepName.PLAN)).output).toEqual({
      scenes: 3,
    });
    await expect(
      reviewQueue().getJobCountByTypes(
        'active',
        'waiting',
        'prioritized',
        'delayed',
      ),
    ).resolves.toBe(0);
    const attempts = await prisma.stepAttempt.findMany({
      where: { stepId: review.id },
    });
    expect(attempts).toHaveLength(1);
    expect(attempts[0].outcome).toBeNull();
    expect(attempts[0].finishedAt).not.toBeNull();

    const waiting = await http()
      .get('/jobs')
      .query({ status: 'WAITING_REVIEW' })
      .expect(200);
    expect(waiting.body).toHaveLength(1);
    expect(waiting.body[0]).toMatchObject({
      id: jobId,
      status: 'WAITING_REVIEW',
      currentStep: 'REVIEW',
      reviewRequired: true,
    });

    const approved = await http()
      .post(`/jobs/${jobId}/review`)
      .send({ decision: 'approve', plan: { scenes: 7 }, note: 'tighter' })
      .expect(200);
    expect(approved.body.id).toBe(jobId);
    expect(approved.body.status).not.toBe('WAITING_REVIEW');
    expect(summarize(approved.body.steps).slice(0, 4)).toEqual([
      ['ANALYZE', 'COMPLETED'],
      ['PLAN', 'COMPLETED'],
      ['REVIEW', 'COMPLETED'],
      ['RENDER', 'QUEUED'],
    ]);

    const decisions = await prisma.reviewDecision.findMany({
      where: { jobId },
    });
    expect(decisions).toHaveLength(1);
    expect(decisions[0]).toMatchObject({
      decision: 'APPROVED',
      plan: { scenes: 7 },
      previousPlan: { scenes: 3 },
      note: 'tighter',
    });
    expect((await stepByName(jobId, StepName.PLAN)).output).toEqual({
      scenes: 7,
    });
    const reviewAfter = await stepByName(jobId, StepName.REVIEW);
    expect(reviewAfter).toMatchObject({
      status: 'COMPLETED',
      output: { approved: true, planRevised: true },
      failureClass: null,
      lastError: null,
    });
    expect(reviewAfter.finishedAt).not.toBeNull();
    await expect(
      prisma.stepAttempt.findMany({ where: { stepId: review.id } }),
    ).resolves.toMatchObject([{ outcome: 'COMPLETED' }]);

    const job = await waitFor(async () => {
      const row = await jobById(jobId);
      return row.status === 'COMPLETED' ? row : null;
    }, 10_000);
    expect(job.completedAt).not.toBeNull();
    const steps = await prisma.videoJobStep.findMany({
      where: { jobId },
      orderBy: { seq: 'asc' },
    });
    expect(summarize(steps)).toEqual([
      ['ANALYZE', 'COMPLETED'],
      ['PLAN', 'COMPLETED'],
      ['REVIEW', 'COMPLETED'],
      ['RENDER', 'COMPLETED'],
      ['PUBLISH', 'COMPLETED'],
      ['NOTIFY', 'COMPLETED'],
    ]);
  });

  it('reject cancels the job and every remaining step and records a REJECTED decision', async () => {
    const jobId = await parkInWaitingReview('review-reject');

    const rejected = await http()
      .post(`/jobs/${jobId}/review`)
      .send({ decision: 'reject', note: 'wrong tone' })
      .expect(200);
    expect(rejected.body).toMatchObject({ id: jobId, status: 'CANCELLED' });
    expect(summarize(rejected.body.steps)).toEqual([
      ['ANALYZE', 'COMPLETED'],
      ['PLAN', 'COMPLETED'],
      ['REVIEW', 'CANCELLED'],
      ['RENDER', 'CANCELLED'],
      ['PUBLISH', 'CANCELLED'],
      ['NOTIFY', 'CANCELLED'],
    ]);

    const decisions = await prisma.reviewDecision.findMany({
      where: { jobId },
    });
    expect(decisions).toHaveLength(1);
    expect(decisions[0]).toMatchObject({
      decision: 'REJECTED',
      plan: null,
      previousPlan: null,
      note: 'wrong tone',
    });
    expect((await stepByName(jobId, StepName.PLAN)).output).toEqual({
      scenes: 3,
    });
    await new Promise((resolve) => setTimeout(resolve, 300));
    expect((await jobById(jobId)).status).toBe('CANCELLED');
    await expect(
      app
        .get<Queue>(getQueueToken(QUEUE_NAMES.RENDER))
        .getJobCountByTypes('active', 'waiting', 'prioritized', 'delayed'),
    ).resolves.toBe(0);
  });

  it('rejects a review decision with 409 when the job is not waiting for review, and 404 for an unknown job', async () => {
    const jobId = await submit('review-not-required', {
      ...body,
      reviewRequired: false,
    });
    await waitFor(async () => {
      const job = await jobById(jobId);
      return job.status === 'COMPLETED' ? job : null;
    }, 10_000);
    expect((await stepByName(jobId, StepName.REVIEW)).output).toEqual({
      skipped: true,
    });

    await http()
      .post(`/jobs/${jobId}/review`)
      .send({ decision: 'approve' })
      .expect(409);
    await http()
      .post(`/jobs/${jobId}/review`)
      .send({ decision: 'reject' })
      .expect(409);
    await http()
      .post('/jobs/does-not-exist/review')
      .send({ decision: 'approve' })
      .expect(404);
    await http()
      .post(`/jobs/${jobId}/review`)
      .send({ decision: 'maybe' })
      .expect(400);

    await expect(prisma.reviewDecision.count()).resolves.toBe(0);
    expect((await jobById(jobId)).status).toBe('COMPLETED');
  });

  it('cancel while WAITING_REVIEW cancels the REVIEW step and a later approve gets 409', async () => {
    const jobId = await parkInWaitingReview('review-cancel');

    const cancelled = await http().post(`/jobs/${jobId}/cancel`).expect(200);
    expect(cancelled.body.status).toBe('CANCELLED');
    expect(summarize(cancelled.body.steps)).toEqual([
      ['ANALYZE', 'COMPLETED'],
      ['PLAN', 'COMPLETED'],
      ['REVIEW', 'CANCELLED'],
      ['RENDER', 'CANCELLED'],
      ['PUBLISH', 'CANCELLED'],
      ['NOTIFY', 'CANCELLED'],
    ]);

    await http()
      .post(`/jobs/${jobId}/review`)
      .send({ decision: 'approve' })
      .expect(409);

    await expect(prisma.reviewDecision.count()).resolves.toBe(0);
    expect((await stepByName(jobId, StepName.REVIEW)).status).toBe('CANCELLED');
    expect((await jobById(jobId)).status).toBe('CANCELLED');
  });
});
