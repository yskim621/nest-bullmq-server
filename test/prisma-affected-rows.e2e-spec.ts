import { INestApplication } from '@nestjs/common';
import { PrismaService } from '../src/prisma/prisma.service.js';
import { createTestApp, truncateAll } from './helpers/db.js';

describe('Prisma affected rows on no-op UPDATE (e2e)', () => {
  let app: INestApplication;
  let prisma: PrismaService;

  beforeAll(async () => {
    app = await createTestApp();
    prisma = app.get(PrismaService);
    await truncateAll(prisma);
  });

  afterAll(async () => {
    await truncateAll(prisma);
    await app.close();
  });

  it('records updateMany.count and $executeRaw return for a same-value UPDATE', async () => {
    const job = await prisma.videoJob.create({
      data: {
        idempotencyKey: 'affected-rows-probe',
        requestFingerprint: 'a'.repeat(64),
        sourceUrl: 'https://example.com/video.mp4',
        title: 'affected rows probe',
        priority: 5,
      },
    });

    const updateManyResult = await prisma.videoJob.updateMany({
      where: { id: job.id },
      data: { priority: 5 },
    });
    const executeRawResult = await prisma.$executeRaw`
      UPDATE video_jobs SET priority = 5 WHERE id = ${job.id}
    `;

    console.log(
      `[affected-rows] updateMany.count=${updateManyResult.count} $executeRaw=${executeRawResult}`,
    );

    expect(typeof updateManyResult.count).toBe('number');
    expect(typeof executeRawResult).toBe('number');
  });
});
