import { DynamicModule, Module } from '@nestjs/common';
import { ProvidersModule } from '../providers/providers.module.js';
import { MaintenanceProcessor } from './maintenance.processor.js';
import { MaintenanceScheduler } from './maintenance.scheduler.js';
import { MaintenanceService } from './maintenance.service.js';
import { QueuesController } from './queues.controller.js';

@Module({})
export class MaintenanceModule {
  static forRoot(options: { workers: boolean }): DynamicModule {
    return {
      module: MaintenanceModule,
      imports: [ProvidersModule],
      providers: [
        MaintenanceService,
        ...(options.workers
          ? [MaintenanceProcessor, MaintenanceScheduler]
          : []),
      ],
      controllers: [QueuesController],
    };
  }
}
