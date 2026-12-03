import {
  Controller,
  Get,
  HttpCode,
  HttpStatus,
  Param,
  Post,
} from '@nestjs/common';
import { DeadLetterView, JobView, StepView } from './job-view.js';
import { JobsService } from './jobs.service.js';

@Controller('dead-letters')
export class DeadLettersController {
  constructor(private readonly jobs: JobsService) {}

  @Get()
  list(): Promise<DeadLetterView[]> {
    return this.jobs.listDeadLetters();
  }

  @Post(':stepId/retry')
  @HttpCode(HttpStatus.OK)
  retry(@Param('stepId') stepId: string): Promise<StepView> {
    return this.jobs.retryDeadLetter(stepId);
  }

  @Post(':stepId/discard')
  @HttpCode(HttpStatus.OK)
  discard(@Param('stepId') stepId: string): Promise<JobView> {
    return this.jobs.discardDeadLetter(stepId);
  }
}
