import { INestApplication } from '@nestjs/common';
import request from 'supertest';
import { createTestApp } from './helpers/db.js';

describe('GET /health (e2e)', () => {
  let app: INestApplication;

  beforeAll(async () => {
    app = await createTestApp();
  });

  afterAll(async () => {
    await app.close();
  });

  it('returns ok with mysql reachable', async () => {
    const res = await request(app.getHttpServer()).get('/health').expect(200);

    expect(res.body).toEqual({ ok: true, mysql: true, redis: true });
  });
});
