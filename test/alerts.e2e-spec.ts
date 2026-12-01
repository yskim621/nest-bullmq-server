import { INestApplication } from '@nestjs/common';
import request from 'supertest';
import { ALERT_SINK } from '../src/alerts/alert.types.js';
import type { AlertSink, DeadLetterAlert } from '../src/alerts/alert.types.js';
import { StepName } from '../src/generated/prisma/enums.js';
import { PrismaService } from '../src/prisma/prisma.service.js';
import { createTestApp, obliterateQueues, truncateAll } from './helpers/db.js';
import { waitFor } from './helpers/wait-for.js';

const body = {
  sourceUrl: 'https://example.com/video.mp4',
  title: 'Alert video',
  priority: 1,
};

class MemoryAlertSink implements AlertSink {
  readonly events: DeadLetterAlert[] = [];

  async deadLetter(event: DeadLetterAlert): Promise<void> {
    this.events.push(event);
  }
}

class RejectingAlertSink implements AlertSink {
  calls = 0;

  deadLetter(): Promise<void> {
    this.calls++;
    return Promise.reject(new Error('sink down'));
  }
}

function harness(app: () => INestApplication, prisma: () => PrismaService) {
  const http = () => request(app().getHttpServer());
  const jobById = (jobId: string) =>
    prisma().videoJob.findUniqueOrThrow({ where: { id: jobId } });
  const stepByName = (jobId: string, name: StepName) =>
    prisma().videoJobStep.findUniqueOrThrow({
      where: { jobId_name: { jobId, name } },
    });
  const waitForJobStatus = (jobId: string, status: string) =>
    waitFor(async () => {
      const job = await jobById(jobId);
      return job.status === status ? job : null;
    }, 10_000);
  const submit = async (key: string, simulate: object): Promise<string> => {
    const res = await http()
      .post('/jobs')
      .set('Idempotency-Key', key)
      .send({ ...body, simulate })
      .expect(202);
    return res.body.jobId;
  };
  return { http, jobById, stepByName, waitForJobStatus, submit };
}

describe('Dead-letter alerts (e2e, memory sink)', () => {
  let app: INestApplication;
  let prisma: PrismaService;
  const sink = new MemoryAlertSink();
  const h = harness(
    () => app,
    () => prisma,
  );

  beforeAll(async () => {
    app = await createTestApp(
      { APP_ROLE: 'all' },
      [],
      [{ token: ALERT_SINK, useValue: sink }],
    );
    prisma = app.get(PrismaService);
  });

  beforeEach(async () => {
    await truncateAll(prisma);
    await obliterateQueues(app);
    sink.events.length = 0;
  });

  afterAll(async () => {
    await truncateAll(prisma);
    await obliterateQueues(app);
    await app.close();
  });

  it('emits one alert when a PERMANENT failure dead-letters the PLAN step', async () => {
    const jobId = await h.submit('alert-permanent', { plan: 'permanent' });
    await h.waitForJobStatus(jobId, 'DEAD_LETTER');
    const plan = await h.stepByName(jobId, StepName.PLAN);

    await waitFor(async () => sink.events.length === 1, 2_000);
    expect(sink.events).toEqual([
      {
        jobId,
        tenantId: 'default',
        stepId: plan.id,
        stepName: 'PLAN',
        epoch: 1,
        attempt: 1,
        failureClass: 'PERMANENT',
        error: 'simulated permanent failure in PLAN',
        at: expect.any(Date),
      },
    ]);
  });

  it('emits one alert when transient retries are exhausted and another after a retry exhausts again', async () => {
    const jobId = await h.submit('alert-exhaust', {
      analyze: 'transient',
      transientFailures: 10,
    });
    await h.waitForJobStatus(jobId, 'DEAD_LETTER');
    const analyze = await h.stepByName(jobId, StepName.ANALYZE);

    await waitFor(async () => sink.events.length === 1, 2_000);
    expect(sink.events[0]).toMatchObject({
      jobId,
      stepId: analyze.id,
      stepName: 'ANALYZE',
      epoch: 1,
      attempt: 4,
      failureClass: 'TRANSIENT',
    });

    await h.http().post(`/dead-letters/${analyze.id}/retry`).expect(200);
    await waitFor(async () => {
      const job = await h.jobById(jobId);
      return job.status === 'DEAD_LETTER' && sink.events.length === 2
        ? job
        : null;
    }, 10_000);
    expect(sink.events[1]).toMatchObject({
      jobId,
      stepId: analyze.id,
      stepName: 'ANALYZE',
      epoch: 2,
      attempt: 4,
      failureClass: 'TRANSIENT',
    });
    expect(sink.events).toHaveLength(2);
  });

  it('emits one alert when a failed render callback dead-letters the RENDER step', async () => {
    const jobId = await h.submit('alert-callback', { renderCallback: 'never' });
    const render = await waitFor(async () => {
      const step = await h.stepByName(jobId, StepName.RENDER);
      return step.status === 'WAITING_CALLBACK' ? step : null;
    }, 10_000);
    if (render.externalRequestId === null) {
      throw new Error('RENDER parked without external_request_id');
    }

    await h
      .http()
      .post('/callbacks/render')
      .send({
        providerRequestId: render.externalRequestId,
        status: 'failed',
        error: 'gpu exploded',
      })
      .expect(200);
    await h.waitForJobStatus(jobId, 'DEAD_LETTER');

    await waitFor(async () => sink.events.length === 1, 2_000);
    expect(sink.events[0]).toMatchObject({
      jobId,
      stepId: render.id,
      stepName: 'RENDER',
      epoch: 1,
      attempt: 1,
      failureClass: 'PERMANENT',
      error: 'gpu exploded',
    });
  });
});

describe('Dead-letter alerts (e2e, rejecting sink)', () => {
  let app: INestApplication;
  let prisma: PrismaService;
  const sink = new RejectingAlertSink();
  const h = harness(
    () => app,
    () => prisma,
  );

  beforeAll(async () => {
    app = await createTestApp(
      { APP_ROLE: 'all' },
      [],
      [{ token: ALERT_SINK, useValue: sink }],
    );
    prisma = app.get(PrismaService);
    await truncateAll(prisma);
    await obliterateQueues(app);
  });

  afterAll(async () => {
    await truncateAll(prisma);
    await obliterateQueues(app);
    await app.close();
  });

  it('still dead-letters the job when the sink rejects', async () => {
    const jobId = await h.submit('alert-reject', { plan: 'permanent' });
    const job = await h.waitForJobStatus(jobId, 'DEAD_LETTER');

    expect(job.status).toBe('DEAD_LETTER');
    await waitFor(async () => sink.calls === 1, 2_000);
    expect((await h.stepByName(jobId, StepName.PLAN)).status).toBe(
      'DEAD_LETTER',
    );
  });
});
