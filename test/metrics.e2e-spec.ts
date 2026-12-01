import { INestApplication } from '@nestjs/common';
import request from 'supertest';
import { JobStatus, StepName } from '../src/generated/prisma/enums.js';
import { PrismaService } from '../src/prisma/prisma.service.js';
import { createTestApp, obliterateQueues, truncateAll } from './helpers/db.js';
import { waitFor } from './helpers/wait-for.js';

const body = {
  sourceUrl: 'https://example.com/video.mp4',
  title: 'Metrics video',
};

const TERMINAL: ReadonlySet<JobStatus> = new Set([
  JobStatus.COMPLETED,
  JobStatus.DEAD_LETTER,
]);

describe('GET /metrics/steps (e2e, APP_ROLE=all)', () => {
  let app: INestApplication;
  let prisma: PrismaService;

  beforeAll(async () => {
    app = await createTestApp({ APP_ROLE: 'all' });
    prisma = app.get(PrismaService);
    await truncateAll(prisma);
    await obliterateQueues(app);
  });

  afterAll(async () => {
    await truncateAll(prisma);
    await obliterateQueues(app);
    await app.close();
  });

  const http = () => request(app.getHttpServer());

  async function submit(key: string, simulate: object): Promise<string> {
    const res = await http()
      .post('/jobs')
      .set('Idempotency-Key', key)
      .send({ ...body, simulate })
      .expect(202);
    return res.body.jobId;
  }

  const settled = (jobId: string) =>
    waitFor(async () => {
      const job = await prisma.videoJob.findUniqueOrThrow({
        where: { id: jobId },
      });
      return TERMINAL.has(job.status) ? job : null;
    }, 10_000);

  it('aggregates attempts, failures, durations and costs per step and per job', async () => {
    const completedId = await submit('metrics-ok', { renderCallback: 'auto' });
    const deadId = await submit('metrics-dead', { plan: 'permanent' });
    const [completed, dead] = await Promise.all([
      settled(completedId),
      settled(deadId),
    ]);
    expect(completed.status).toBe('COMPLETED');
    expect(dead.status).toBe('DEAD_LETTER');

    const res = await http().get('/metrics/steps').expect(200);
    const { steps, jobs } = res.body;

    expect(Object.keys(steps).sort()).toEqual(Object.values(StepName).sort());
    expect(steps.PLAN.attempts).toBe(2);
    expect(steps.PLAN.completed).toBe(1);
    expect(steps.PLAN.failed).toEqual({ TRANSIENT: 0, HANG: 0, PERMANENT: 1 });
    expect(steps.PLAN.failureRate).toBe(0.5);
    expect(steps.PLAN.costCents).toBe(1);
    expect(steps.ANALYZE.attempts).toBe(2);
    expect(steps.ANALYZE.failureRate).toBe(0);
    expect(steps.ANALYZE.costCents).toBe(10);
    expect(steps.REVIEW.completed).toBe(1);
    expect(steps.REVIEW.costCents).toBe(0);
    expect(steps.RENDER.completed).toBe(1);
    expect(steps.RENDER.costCents).toBe(20);
    expect(steps.PUBLISH.costCents).toBe(2);
    expect(steps.NOTIFY.costCents).toBe(0);
    for (const name of Object.values(StepName)) {
      const step = steps[name];
      if (step.completed > 0) {
        expect(typeof step.avgDurationMs).toBe('number');
        expect(step.avgDurationMs).toBeGreaterThanOrEqual(0);
      }
      expect(Number.isInteger(step.attempts)).toBe(true);
    }

    expect(jobs.total).toBe(2);
    expect(jobs.byStatus.COMPLETED).toBe(1);
    expect(jobs.byStatus.DEAD_LETTER).toBe(1);
    expect(Object.keys(jobs.byStatus).sort()).toEqual(
      Object.values(JobStatus).sort(),
    );
    expect(jobs.costCents).toBe(33);

    const completedView = await http().get(`/jobs/${completedId}`).expect(200);
    expect(completedView.body.costCents).toBe(28);
    const deadView = await http().get(`/jobs/${deadId}`).expect(200);
    expect(deadView.body.costCents).toBe(5);
  });
});
