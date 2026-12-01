import { INestApplication } from '@nestjs/common';
import request from 'supertest';
import { PrismaService } from '../src/prisma/prisma.service.js';
import { QUEUE_NAMES } from '../src/queue/queue.constants.js';
import { createTestApp, obliterateQueues, truncateAll } from './helpers/db.js';

const body = {
  sourceUrl: 'https://example.com/video.mp4',
  title: 'Stats video',
};

describe('GET /queues/stats (e2e, APP_ROLE=api)', () => {
  let app: INestApplication;
  let prisma: PrismaService;

  beforeAll(async () => {
    app = await createTestApp({ APP_ROLE: 'api' });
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

  it('reports empty queues and a null oldest age when nothing is queued', async () => {
    const res = await http().get('/queues/stats').expect(200);

    expect(Object.keys(res.body.queues).sort()).toEqual(
      Object.values(QUEUE_NAMES).sort(),
    );
    expect(res.body.queues[QUEUE_NAMES.ANALYZE]).toEqual({
      waiting: 0,
      active: 0,
      delayed: 0,
      failed: 0,
      completed: 0,
    });
    expect(res.body.db).toEqual({ queued: 0, oldestQueuedAgeMs: null });
  });

  it('counts waiting and prioritized analyze jobs together and mirrors the QUEUED rows from MySQL', async () => {
    await http()
      .post('/jobs')
      .set('Idempotency-Key', 'stats-1')
      .send(body)
      .expect(202);
    await http()
      .post('/jobs')
      .set('Idempotency-Key', 'stats-2')
      .send({ ...body, priority: 3 })
      .expect(202);

    const res = await http().get('/queues/stats').expect(200);

    expect(res.body.queues[QUEUE_NAMES.ANALYZE]).toEqual({
      waiting: 2,
      active: 0,
      delayed: 0,
      failed: 0,
      completed: 0,
    });
    for (const name of Object.values(QUEUE_NAMES)) {
      if (name === QUEUE_NAMES.ANALYZE) continue;
      expect(res.body.queues[name].waiting).toBe(0);
    }
    expect(res.body.db.queued).toBe(2);
    expect(res.body.db.oldestQueuedAgeMs).toBeGreaterThanOrEqual(0);
    expect(Number.isInteger(res.body.db.oldestQueuedAgeMs)).toBe(true);
  });
});
