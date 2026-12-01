import { getQueueToken } from '@nestjs/bullmq';
import { INestApplication } from '@nestjs/common';
import { Queue } from 'bullmq';
import request from 'supertest';
import { PrismaService } from '../src/prisma/prisma.service.js';
import { QUEUE_NAMES } from '../src/queue/queue.constants.js';
import { createTestApp, obliterateQueues, truncateAll } from './helpers/db.js';

const body = {
  sourceUrl: 'https://example.com/video.mp4',
  title: 'My video',
  options: { quality: 'high' },
  priority: 3,
};

describe('Jobs API (e2e)', () => {
  let app: INestApplication;
  let prisma: PrismaService;
  let analyze: Queue;

  beforeAll(async () => {
    app = await createTestApp({ APP_ROLE: 'api' });
    prisma = app.get(PrismaService);
    analyze = app.get<Queue>(getQueueToken(QUEUE_NAMES.ANALYZE));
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

  const pendingCount = () =>
    analyze.getJobCountByTypes('waiting', 'prioritized');

  const post = (key: string | null, payload: object = body) => {
    const req = request(app.getHttpServer()).post('/jobs');
    return key === null
      ? req.send(payload)
      : req.set('Idempotency-Key', key).send(payload);
  };

  describe('POST /jobs', () => {
    it('accepts a new job with 202, creates 5 steps and enqueues the first one', async () => {
      const res = await post('key-1').expect(202);

      expect(res.body).toEqual({
        jobId: expect.any(String),
        status: 'QUEUED',
        statusUrl: `/jobs/${res.body.jobId}`,
      });
      expect(res.headers['idempotent-replayed']).toBeUndefined();
      expect(res.headers['x-correlation-id']).toBe(res.body.jobId);

      const steps = await prisma.videoJobStep.findMany({
        where: { jobId: res.body.jobId },
        orderBy: { seq: 'asc' },
      });
      expect(steps.map((s) => [s.name, s.status])).toEqual([
        ['ANALYZE', 'QUEUED'],
        ['PLAN', 'PENDING'],
        ['REVIEW', 'PENDING'],
        ['RENDER', 'PENDING'],
        ['PUBLISH', 'PENDING'],
        ['NOTIFY', 'PENDING'],
      ]);
      await expect(pendingCount()).resolves.toBe(1);
      const queued = await analyze.getJob(`${steps[0].id}_1`);
      expect(queued?.data).toEqual({
        stepId: steps[0].id,
        jobId: res.body.jobId,
      });
      expect(queued?.opts.priority).toBe(3);
    });

    it('replays the same key with the same body as 200 + Idempotent-Replayed', async () => {
      const first = await post('key-2').expect(202);
      const second = await post('key-2').expect(200);

      expect(second.headers['idempotent-replayed']).toBe('true');
      expect(second.headers['x-correlation-id']).toBe(first.body.jobId);
      expect(second.body).toEqual(first.body);
      await expect(prisma.videoJob.count()).resolves.toBe(1);
      await expect(pendingCount()).resolves.toBe(1);
    });

    it('rejects the same key with a different body as 422', async () => {
      await post('key-3').expect(202);
      await post('key-3', { ...body, title: 'Other title' }).expect(422);

      await expect(prisma.videoJob.count()).resolves.toBe(1);
    });

    it('rejects a missing Idempotency-Key and an invalid body with 400', async () => {
      await post(null).expect(400);
      await post('x'.repeat(129)).expect(400);
      await post('key-4', { ...body, sourceUrl: 'not a url' }).expect(400);
      await post('key-4', { ...body, title: '' }).expect(400);
      await post('key-4', { ...body, priority: 11 }).expect(400);
      await post('key-4', { ...body, simulate: { analyze: 'explode' } }).expect(
        400,
      );

      await expect(prisma.videoJob.count()).resolves.toBe(0);
      await expect(pendingCount()).resolves.toBe(0);
    });

    it('creates exactly one job for 10 concurrent requests with the same key', async () => {
      const responses = await Promise.all(
        Array.from({ length: 10 }, () => post('key-5')),
      );

      const statuses = responses.map((r) => r.status).sort((a, b) => a - b);
      expect(statuses).toEqual([
        200, 200, 200, 200, 200, 200, 200, 200, 200, 202,
      ]);
      const jobIds = new Set(responses.map((r) => r.body.jobId));
      expect(jobIds.size).toBe(1);
      await expect(prisma.videoJob.count()).resolves.toBe(1);
      await expect(pendingCount()).resolves.toBe(1);
    });
  });

  describe('GET /jobs/:id', () => {
    it('returns the job with 5 steps and an attempt summary', async () => {
      const created = await post('key-6', {
        ...body,
        callbackUrl: 'https://example.com/hook',
      }).expect(202);

      const res = await request(app.getHttpServer())
        .get(`/jobs/${created.body.jobId}`)
        .expect(200);

      expect(res.headers['x-correlation-id']).toBe(created.body.jobId);
      expect(res.body).toMatchObject({
        id: created.body.jobId,
        status: 'QUEUED',
        currentStep: 'ANALYZE',
        priority: 3,
        title: 'My video',
        sourceUrl: 'https://example.com/video.mp4',
        callbackUrl: 'https://example.com/hook',
        tenantId: 'default',
        reviewRequired: false,
        completedAt: null,
        attempts: { total: 0, lastOutcome: null },
      });
      expect(typeof res.body.createdAt).toBe('string');
      expect(res.body.steps).toHaveLength(6);
      expect(res.body.steps[0]).toEqual({
        id: expect.any(String),
        name: 'ANALYZE',
        status: 'QUEUED',
        attempt: 0,
        maxAttempts: 4,
        epoch: 1,
        failureClass: null,
        lastError: null,
        externalRequestId: null,
        startedAt: null,
        finishedAt: null,
      });
    });

    it('returns 404 for an unknown id', async () => {
      await request(app.getHttpServer())
        .get('/jobs/does-not-exist')
        .expect(404);
    });
  });

  describe('POST /jobs/:id/cancel', () => {
    it('cancels a queued job, removes the queued step job and rejects a second cancel with 409', async () => {
      const created = await post('key-7').expect(202);
      await expect(pendingCount()).resolves.toBe(1);

      const res = await request(app.getHttpServer())
        .post(`/jobs/${created.body.jobId}/cancel`)
        .expect(200);

      expect(res.body.status).toBe('CANCELLED');
      expect(
        res.body.steps.every(
          (s: { status: string }) => s.status === 'CANCELLED',
        ),
      ).toBe(true);
      await expect(pendingCount()).resolves.toBe(0);

      await request(app.getHttpServer())
        .post(`/jobs/${created.body.jobId}/cancel`)
        .expect(409);
      await request(app.getHttpServer())
        .post('/jobs/does-not-exist/cancel')
        .expect(404);
    });
  });

  describe('GET /jobs', () => {
    it('lists jobs filtered by status', async () => {
      const cancelled = await post('key-8a').expect(202);
      const queued = await post('key-8b').expect(202);
      await request(app.getHttpServer())
        .post(`/jobs/${cancelled.body.jobId}/cancel`)
        .expect(200);

      const byStatus = await request(app.getHttpServer())
        .get('/jobs?status=CANCELLED')
        .expect(200);
      expect(byStatus.body.map((j: { id: string }) => j.id)).toEqual([
        cancelled.body.jobId,
      ]);

      const all = await request(app.getHttpServer()).get('/jobs').expect(200);
      const byId = (a: string, b: string) => a.localeCompare(b);
      expect(all.body.map((j: { id: string }) => j.id).sort(byId)).toEqual(
        [cancelled.body.jobId, queued.body.jobId].sort(byId),
      );

      await request(app.getHttpServer()).get('/jobs?status=NOPE').expect(400);
    });
  });
});
