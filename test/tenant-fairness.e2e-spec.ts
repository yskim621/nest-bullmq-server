import { getQueueToken } from '@nestjs/bullmq';
import { INestApplication } from '@nestjs/common';
import { Queue } from 'bullmq';
import request from 'supertest';
import { VideoJob } from '../src/generated/prisma/client.js';
import { StepName } from '../src/generated/prisma/enums.js';
import { PrismaService } from '../src/prisma/prisma.service.js';
import { QUEUE_NAMES } from '../src/queue/queue.constants.js';
import { createTestApp, obliterateQueues, truncateAll } from './helpers/db.js';
import { waitFor } from './helpers/wait-for.js';

const body = {
  sourceUrl: 'https://example.com/video.mp4',
  title: 'Tenant video',
  priority: 1,
};

describe('Tenant fairness gate (e2e, TENANT_MAX_ACTIVE=1, TENANT_DEFER_MS=100, CONCURRENCY_ANALYZE=4)', () => {
  let app: INestApplication;
  let prisma: PrismaService;

  beforeAll(async () => {
    app = await createTestApp({
      APP_ROLE: 'all',
      TENANT_MAX_ACTIVE: '1',
      TENANT_DEFER_MS: '100',
      CONCURRENCY_ANALYZE: '4',
      STEP_TIMEOUT_MS: '2000',
    });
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

  const analyzeQueue = () =>
    app.get<Queue>(getQueueToken(QUEUE_NAMES.ANALYZE));
  const submit = async (
    key: string,
    tenantId: string,
    simulate: object,
  ): Promise<string> => {
    const res = await request(app.getHttpServer())
      .post('/jobs')
      .set('Idempotency-Key', key)
      .send({ ...body, tenantId, simulate })
      .expect(202);
    return res.body.jobId;
  };
  const completedAtOf = (jobs: VideoJob[], id: string): number => {
    const job = jobs.find((j) => j.id === id);
    if (!job?.completedAt) throw new Error(`job ${id} has no completedAt`);
    return job.completedAt.getTime();
  };

  it('registers the ANALYZE worker with concurrency 4', async () => {
    const { AnalyzeProcessor } = await import(
      '../src/pipeline/processors/analyze.processor.js'
    );
    expect(app.get(AnalyzeProcessor).worker.opts.concurrency).toBe(4);
  });

  it('slow tenant-A jobs are deferred behind each other without starving tenant B, and deferrals consume no attempts', async () => {
    const slow = { slowMs: 400, renderCallback: 'auto' };
    const a1 = await submit('tf-a1', 'A', slow);
    await waitFor(async () => {
      const step = await prisma.videoJobStep.findUniqueOrThrow({
        where: { jobId_name: { jobId: a1, name: StepName.ANALYZE } },
      });
      return step.status === 'RUNNING' ? step : null;
    }, 5_000, 10);

    const [a2, a3, b] = await Promise.all([
      submit('tf-a2', 'A', slow),
      submit('tf-a3', 'A', slow),
      submit('tf-b', 'B', { renderCallback: 'auto' }),
    ]);
    const ids = [a1, a2, a3, b];

    const delayed = await waitFor(
      async () => {
        const count = await analyzeQueue().getJobCountByTypes('delayed');
        return count > 0 ? count : null;
      },
      5_000,
      10,
    );
    expect(delayed).toBeGreaterThanOrEqual(1);
    const gated = await prisma.videoJobStep.findMany({
      where: { jobId: { in: [a2, a3] }, name: StepName.ANALYZE },
    });
    expect(gated.every((s) => s.status === 'QUEUED' && s.attempt === 0)).toBe(
      true,
    );

    const jobs = await waitFor(
      async () => {
        const rows = await prisma.videoJob.findMany({
          where: { id: { in: ids } },
        });
        return rows.length === 4 && rows.every((r) => r.status === 'COMPLETED')
          ? rows
          : null;
      },
      20_000,
      100,
    );

    const bDone = completedAtOf(jobs, b);
    const aDone = [a1, a2, a3]
      .map((id) => completedAtOf(jobs, id))
      .sort((x, y) => x - y);
    expect(bDone).toBeLessThan(aDone[1]);

    const attempts = await prisma.stepAttempt.findMany({
      where: { step: { jobId: { in: [a1, a2, a3] } } },
      select: { stepId: true, outcome: true },
    });
    expect(attempts).toHaveLength(18);
    expect(new Set(attempts.map((a) => a.stepId)).size).toBe(18);
    expect(attempts.every((a) => a.outcome === 'COMPLETED')).toBe(true);
  }, 30_000);
});
