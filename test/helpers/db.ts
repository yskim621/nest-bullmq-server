import { INestApplication } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { AppConfig } from '../../src/config/env.js';
import { PrismaService } from '../../src/prisma/prisma.service.js';

const TEST_ENV_DEFAULTS: Partial<Record<keyof AppConfig, string>> = {
  QUEUE_PREFIX: 'nq-test',
  STEP_TIMEOUT_MS: '300',
  LEASE_MS: '1000',
  HEARTBEAT_MS: '200',
  CALLBACK_TIMEOUT_MS: '500',
  RECONCILE_INTERVAL_MS: '500',
  BACKOFF_BASE_MS: '50',
  BACKOFF_MAX_MS: '200',
};

export async function truncateAll(prisma: PrismaService): Promise<void> {
  await prisma.platformPost.deleteMany();
  await prisma.callbackEvent.deleteMany();
  await prisma.stepAttempt.deleteMany();
  await prisma.videoJobStep.deleteMany();
  await prisma.videoJob.deleteMany();
}

export async function createTestApp(
  overrides: Partial<Record<keyof AppConfig, string>> = {},
): Promise<INestApplication> {
  Object.assign(process.env, TEST_ENV_DEFAULTS, overrides);
  const { AppModule } = await import('../../src/app.module.js');
  const moduleRef = await Test.createTestingModule({ imports: [AppModule] }).compile();
  const app = moduleRef.createNestApplication();
  await app.init();
  return app;
}
