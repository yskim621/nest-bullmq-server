import 'dotenv/config';
import { getQueueToken } from '@nestjs/bullmq';
import { INestApplication, Provider } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { Queue } from 'bullmq';
import { AppConfig } from '../../src/config/env.js';
import { PrismaService } from '../../src/prisma/prisma.service.js';
import { QUEUE_NAMES } from '../../src/queue/queue.constants.js';

const TEST_ENV_DEFAULTS: Partial<Record<keyof AppConfig, string>> = {
  QUEUE_PREFIX: 'nq-test',
  STEP_TIMEOUT_MS: '300',
  LEASE_MS: '1000',
  HEARTBEAT_MS: '200',
  CALLBACK_TIMEOUT_MS: '500',
  RECONCILE_INTERVAL_MS: '500',
  BACKOFF_BASE_MS: '50',
  BACKOFF_MAX_MS: '200',
  TENANT_DEFER_MS: '200',
  RATE_LIMIT_PAUSE_MS: '300',
};

export async function truncateAll(prisma: PrismaService): Promise<void> {
  await prisma.reviewDecision.deleteMany();
  await prisma.platformPost.deleteMany();
  await prisma.callbackEvent.deleteMany();
  await prisma.stepAttempt.deleteMany();
  await prisma.videoJobStep.deleteMany();
  await prisma.videoJob.deleteMany();
}

export async function obliterateQueues(app: INestApplication): Promise<void> {
  await Promise.all(
    Object.values(QUEUE_NAMES).map((name) =>
      app.get<Queue>(getQueueToken(name)).obliterate({ force: true }),
    ),
  );
}

export async function createTestApp(
  overrides: Partial<Record<keyof AppConfig, string>> = {},
  extraProviders: Provider[] = [],
  overrideProviders: Array<{ token: unknown; useValue: unknown }> = [],
): Promise<INestApplication> {
  Object.assign(process.env, TEST_ENV_DEFAULTS, overrides);
  const { AppModule } = await import('../../src/app.module.js');
  const builder = Test.createTestingModule({
    imports: [AppModule],
    providers: extraProviders,
  });
  for (const { token, useValue } of overrideProviders) {
    builder.overrideProvider(token).useValue(useValue);
  }
  const moduleRef = await builder.compile();
  const app = moduleRef.createNestApplication();
  await app.init();
  return app;
}
