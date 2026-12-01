import { Controller, Get } from '@nestjs/common';
import { MaintenanceService, PlatformStats } from './maintenance.service.js';

@Controller('queues')
export class QueuesController {
  constructor(private readonly maintenance: MaintenanceService) {}

  @Get('stats')
  stats(): Promise<PlatformStats> {
    return this.maintenance.stats();
  }
}
