import { getQueueToken } from '@nestjs/bullmq';
import { INestApplication } from '@nestjs/common';
import { Queue } from 'bullmq';
import request from 'supertest';
import { StepName } from '../src/generated/prisma/enums.js';
import { StepDispatcher } from '../src/pipeline/step-dispatcher.js';
import { QUEUE_NAMES } from '../src/queue/queue.constants.js';
import { createTestApp, obliterateQueues } from './helpers/db.js';

describe('QueueModule (e2e)', () => {
  let app: INestApplication;

  beforeAll(async () => {
    app = await createTestApp({ APP_ROLE: 'api' });
  });

  beforeEach(async () => {
    await obliterateQueues(app);
  });

  afterAll(async () => {
    await obliterateQueues(app);
    await app.close();
  });

  it.each(Object.values(QUEUE_NAMES))(
    'registers queue %s with the test prefix',
    (name) => {
      const queue = app.get<Queue>(getQueueToken(name));

      expect(queue.name).toBe(name);
      expect(queue.opts.prefix).toBe('nq-test');
      expect(queue.opts.defaultJobOptions).toEqual({
        removeOnComplete: { age: 3600 },
        removeOnFail: { age: 86400 },
      });
    },
  );

  it('reports redis reachable on /health', async () => {
    const res = await request(app.getHttpServer()).get('/health').expect(200);

    expect(res.body.redis).toBe(true);
  });

  it('enqueueStep adds a job to the step queue and removeStepJob removes it', async () => {
    const dispatcher = app.get(StepDispatcher);
    const step = {
      id: 'e2e-step',
      jobId: 'e2e-job',
      name: StepName.RENDER,
      epoch: 2,
    };

    await dispatcher.enqueueStep(step, 9);
    const job = await app
      .get<Queue>(getQueueToken(QUEUE_NAMES.RENDER))
      .getJob('e2e-step_2');

    expect(job?.name).toBe('step');
    expect(job?.data).toEqual({ stepId: 'e2e-step', jobId: 'e2e-job' });
    expect(job?.opts).toMatchObject({
      priority: 9,
      attempts: 4,
      backoff: { type: 'custom' },
      removeOnComplete: { age: 3600 },
      removeOnFail: { age: 86400 },
    });

    await expect(dispatcher.removeStepJob(step)).resolves.toBe(true);
    await expect(dispatcher.removeStepJob(step)).resolves.toBe(false);
  });
});
