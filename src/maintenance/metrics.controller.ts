import { Controller, Get } from '@nestjs/common';
import { MetricsService, StepMetrics } from './metrics.service.js';

@Controller('metrics')
export class MetricsController {
  constructor(private readonly metrics: MetricsService) {}

  @Get('steps')
  steps(): Promise<StepMetrics> {
    return this.metrics.steps();
  }
}
