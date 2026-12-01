import {
  ConflictException,
  Controller,
  Get,
  HttpCode,
  HttpStatus,
  NotFoundException,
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
  async retry(@Param('stepId') stepId: string): Promise<StepView> {
    const result = await this.jobs.retryDeadLetter(stepId);
    if (result === null)
      throw new NotFoundException(`Step ${stepId} not found`);
    if (result === 'not_dead_letter') {
      throw new ConflictException(`Step ${stepId} is not a dead letter`);
    }
    return result;
  }

  @Post(':stepId/discard')
  @HttpCode(HttpStatus.OK)
  async discard(@Param('stepId') stepId: string): Promise<JobView> {
    const result = await this.jobs.discardDeadLetter(stepId);
    if (result === null)
      throw new NotFoundException(`Step ${stepId} not found`);
    if (result === 'not_dead_letter') {
      throw new ConflictException(`Step ${stepId} is not a dead letter`);
    }
    return result;
  }
}
