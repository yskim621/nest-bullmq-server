import { DynamicModule, Module } from '@nestjs/common';
import { ProvidersModule } from '../providers/providers.module.js';
import { MaintenanceProcessor } from './maintenance.processor.js';
import { MaintenanceScheduler } from './maintenance.scheduler.js';
import { MaintenanceService } from './maintenance.service.js';
import { MetricsController } from './metrics.controller.js';
import { MetricsService } from './metrics.service.js';
import { QueuesController } from './queues.controller.js';

@Module({})
export class MaintenanceModule {
  static forRoot(options: { workers: boolean }): DynamicModule {
    return {
      module: MaintenanceModule,
      imports: [ProvidersModule],
      providers: [
        MaintenanceService,
        MetricsService,
        ...(options.workers
          ? [MaintenanceProcessor, MaintenanceScheduler]
          : []),
      ],
      controllers: [QueuesController, MetricsController],
    };
  }
}
