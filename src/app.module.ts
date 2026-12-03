import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { APP_FILTER } from '@nestjs/core';
import { AlertsModule } from './alerts/alerts.module.js';
import { CallbacksModule } from './callbacks/callbacks.module.js';
import { ApiExceptionFilter } from './common/errors/api-exception.filter.js';
import { loadConfig } from './config/env.js';
import { HealthController } from './health/health.controller.js';
import { JobsModule } from './jobs/jobs.module.js';
import { MaintenanceModule } from './maintenance/maintenance.module.js';
import { PipelineModule } from './pipeline/pipeline.module.js';
import { PrismaModule } from './prisma/prisma.module.js';

const role = loadConfig(process.env).APP_ROLE;

@Module({
  imports: [
    ConfigModule.forRoot({ isGlobal: true, validate: loadConfig }),
    AlertsModule,
    PrismaModule,
    PipelineModule.forRoot({ workers: role !== 'api' }),
    JobsModule,
    CallbacksModule,
    MaintenanceModule.forRoot({ workers: role !== 'api' }),
  ],
  controllers: [HealthController],
  providers: [{ provide: APP_FILTER, useClass: ApiExceptionFilter }],
})
export class AppModule {}
