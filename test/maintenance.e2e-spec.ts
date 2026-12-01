import { getQueueToken } from '@nestjs/bullmq';
import { INestApplication } from '@nestjs/common';
import { Queue } from 'bullmq';
import request from 'supertest';
import { StepName } from '../src/generated/prisma/enums.js';
import { MaintenanceService } from '../src/maintenance/maintenance.service.js';
import { StepStateMachine } from '../src/pipeline/step-state-machine.js';
import { PrismaService } from '../src/prisma/prisma.service.js';
import { QUEUE_NAMES } from '../src/queue/queue.constants.js';
import { createTestApp, obliterateQueues, truncateAll } from './helpers/db.js';
import { waitFor } from './helpers/wait-for.js';

const body = {
  sourceUrl: 'https://example.com/video.mp4',
  title: 'Maintenance video',
  priority: 2,
};

describe('Maintenance sweeps (e2e, APP_ROLE=all)', () => {
  let app: INestApplication;
  let prisma: PrismaService;
  let maintenance: MaintenanceService;
  let maintenanceQueue: Queue;

  beforeAll(async () => {
    app = await createTestApp({ APP_ROLE: 'all' });
    prisma = app.get(PrismaService);
    maintenance = app.get(MaintenanceService);
    maintenanceQueue = app.get<Queue>(getQueueToken(QUEUE_NAMES.MAINTENANCE));
    await maintenanceQueue.pause();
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
  const ageStep = (stepId: string) =>
    prisma.$executeRaw`UPDATE video_job_steps SET updated_at = DATE_SUB(NOW(3), INTERVAL 2 SECOND) WHERE id = ${stepId}`;

  async function submit(key: string, simulate?: object): Promise<string> {
    const res = await http()
      .post('/jobs')
      .set('Idempotency-Key', key)
      .send(simulate ? { ...body, simulate } : body)
      .expect(202);
    return res.body.jobId;
  }

  const waitForJobStatus = (jobId: string, status: string) =>
    waitFor(async () => {
      const job = await jobById(jobId);
      return job.status === status ? job : null;
    }, 10_000);

  const waitForRenderWaiting = (jobId: string, epoch: number) =>
    waitFor(async () => {
      const step = await stepByName(jobId, StepName.RENDER);
      return step.status === 'WAITING_CALLBACK' && step.epoch === epoch
        ? step
        : null;
    }, 10_000);

  it('registers the four job schedulers on the maintenance queue at bootstrap', async () => {
    const schedulers = await maintenanceQueue.getJobSchedulers();

    expect(
      schedulers
        .map((s) => ({ id: s.key, name: s.name, every: s.every }))
        .sort((a, b) => a.id.localeCompare(b.id)),
    ).toEqual([
      { id: 'callback-timeout', name: 'callback-timeout', every: 500 },
      { id: 'reconcile', name: 'reconcile', every: 500 },
      { id: 'retention', name: 'retention', every: 3_600_000 },
      { id: 'stale-lease', name: 'stale-lease', every: 500 },
    ]);
  });

  describe('sweeps', () => {
    beforeEach(async () => {
      await truncateAll(prisma);
      await obliterateQueues(app);
    });

    it('reconcileQueued re-adds a QUEUED step whose Redis job is missing, once, and the job then runs to COMPLETED', async () => {
      const sm = app.get(StepStateMachine);
      const { job, firstStep } = await sm.createJob({
        idempotencyKey: 'reconcile-1',
        requestFingerprint: 'r'.repeat(64),
        tenantId: 'default',
        reviewRequired: false,
        sourceUrl: body.sourceUrl,
        title: body.title,
        options: null,
        callbackUrl: null,
        priority: 2,
        simulate: null,
      });
      await expect(
        queue(QUEUE_NAMES.ANALYZE).getJob(`${firstStep.id}_1`),
      ).resolves.toBeUndefined();

      await expect(maintenance.reconcileQueued()).resolves.toBe(0);

      await ageStep(firstStep.id);
      await expect(maintenance.reconcileQueued()).resolves.toBe(1);
      const added = await queue(QUEUE_NAMES.ANALYZE).getJob(
        `${firstStep.id}_1`,
      );
      expect(added?.data).toEqual({ stepId: firstStep.id, jobId: job.id });
      expect(added?.opts.priority).toBe(2);

      await expect(maintenance.reconcileQueued()).resolves.toBe(0);

      const done = await waitForJobStatus(job.id, 'COMPLETED');
      expect(done.completedAt).not.toBeNull();
    });

    it('resolveCallbackTimeouts completes a timed-out RENDER when the provider reports succeeded', async () => {
      const jobId = await submit('cb-timeout-succeeded', {
        renderCallback: 'never',
        renderStatus: 'succeeded',
      });
      const render = await waitForRenderWaiting(jobId, 1);

      await expect(maintenance.resolveCallbackTimeouts()).resolves.toBe(0);

      await ageStep(render.id);
      await expect(maintenance.resolveCallbackTimeouts()).resolves.toBe(1);

      expect(await stepByName(jobId, StepName.RENDER)).toMatchObject({
        status: 'COMPLETED',
        epoch: 1,
        output: {
          outputUrl: `https://render.stub/${render.externalRequestId}.mp4`,
        },
      });
      await waitForJobStatus(jobId, 'COMPLETED');
    });

    it('resolveCallbackTimeouts dead-letters a timed-out RENDER when the provider reports failed', async () => {
      const jobId = await submit('cb-timeout-failed', {
        renderCallback: 'never',
        renderStatus: 'failed',
      });
      const render = await waitForRenderWaiting(jobId, 1);
      await ageStep(render.id);

      await expect(maintenance.resolveCallbackTimeouts()).resolves.toBe(1);

      expect(await stepByName(jobId, StepName.RENDER)).toMatchObject({
        status: 'DEAD_LETTER',
        failureClass: 'PERMANENT',
        lastError: 'provider reported failure',
      });
      expect((await jobById(jobId)).status).toBe('DEAD_LETTER');
      expect((await stepByName(jobId, StepName.PUBLISH)).status).toBe(
        'PENDING',
      );
    });

    it('resolveCallbackTimeouts requeues a timed-out RENDER into epoch 2 when the provider status is unknown', async () => {
      const jobId = await submit('cb-timeout-unknown', {
        renderCallback: 'never',
      });
      const render = await waitForRenderWaiting(jobId, 1);
      await ageStep(render.id);

      await expect(maintenance.resolveCallbackTimeouts()).resolves.toBe(1);

      const again = await waitForRenderWaiting(jobId, 2);
      expect(again).toMatchObject({
        status: 'WAITING_CALLBACK',
        epoch: 2,
        attempt: 2,
        failureClass: 'TRANSIENT',
        lastError: 'callback timeout',
      });
      expect(again.externalRequestId).not.toBe(render.externalRequestId);
      expect((await jobById(jobId)).status).toBe('RUNNING');
    });

    it('purgeExpired deletes terminal jobs past retention with their steps, attempts and posts but keeps dead letters', async () => {
      const completedId = await submit('purge-completed');
      const deadId = await submit('purge-dead', { plan: 'permanent' });
      await waitForJobStatus(completedId, 'COMPLETED');
      await waitForJobStatus(deadId, 'DEAD_LETTER');
      await expect(
        prisma.platformPost.count({ where: { jobId: completedId } }),
      ).resolves.toBe(1);

      await expect(maintenance.purgeExpired()).resolves.toBe(0);

      await prisma.$executeRaw`UPDATE video_jobs SET completed_at = DATE_SUB(NOW(3), INTERVAL 8 DAY), updated_at = DATE_SUB(NOW(3), INTERVAL 8 DAY) WHERE id IN (${completedId}, ${deadId})`;
      await expect(maintenance.purgeExpired()).resolves.toBe(1);

      await expect(
        prisma.videoJob.count({ where: { id: completedId } }),
      ).resolves.toBe(0);
      await expect(
        prisma.videoJobStep.count({ where: { jobId: completedId } }),
      ).resolves.toBe(0);
      await expect(
        prisma.stepAttempt.count({ where: { step: { jobId: completedId } } }),
      ).resolves.toBe(0);
      await expect(
        prisma.platformPost.count({ where: { jobId: completedId } }),
      ).resolves.toBe(0);

      expect((await jobById(deadId)).status).toBe('DEAD_LETTER');
      await expect(
        prisma.videoJobStep.count({ where: { jobId: deadId } }),
      ).resolves.toBe(6);
    });
  });
});
