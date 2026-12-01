import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { loadConfig } from './config/env.js';
import { HealthController } from './health/health.controller.js';
import { JobsModule } from './jobs/jobs.module.js';
import { PrismaModule } from './prisma/prisma.module.js';
import { QueueModule } from './queue/queue.module.js';

@Module({
  imports: [ConfigModule.forRoot({ isGlobal: true, validate: loadConfig }), PrismaModule, QueueModule, JobsModule],
  controllers: [HealthController],
})
export class AppModule {}
