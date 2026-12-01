import {
  BadRequestException,
  Body,
  ConflictException,
  Controller,
  Get,
  Headers,
  HttpCode,
  HttpStatus,
  NotFoundException,
  Param,
  Post,
  Query,
  Res,
  StandardSchemaValidationPipe,
  UnprocessableEntityException,
  UsePipes,
} from '@nestjs/common';
import type { Response } from 'express';
import { JobView } from './job-view.js';
import type {
  CreateJobDto,
  ListJobsQuery,
  ReviewDecisionDto,
} from './jobs.schemas.js';
import {
  createJobSchema,
  idempotencyKeySchema,
  listJobsQuerySchema,
  reviewDecisionSchema,
} from './jobs.schemas.js';
import { JobsService } from './jobs.service.js';
import { requestFingerprint } from './request-fingerprint.js';

type SubmitResponse = {
  jobId: string;
  status: JobView['status'];
  statusUrl: string;
};

function toSubmitResponse(job: JobView): SubmitResponse {
  return { jobId: job.id, status: job.status, statusUrl: `/jobs/${job.id}` };
}

@Controller('jobs')
@UsePipes(StandardSchemaValidationPipe)
export class JobsController {
  constructor(private readonly jobs: JobsService) {}

  @Post()
  async submit(
    @Headers('idempotency-key') idempotencyKeyHeader: unknown,
    @Body({ schema: createJobSchema }) body: CreateJobDto,
    @Res({ passthrough: true }) res: Response,
  ): Promise<SubmitResponse> {
    const key = idempotencyKeySchema.safeParse(idempotencyKeyHeader);
    if (!key.success) {
      throw new BadRequestException(
        'Idempotency-Key header is required (1-128 characters)',
      );
    }
    const result = await this.jobs.submit(
      key.data,
      body,
      requestFingerprint('POST', '/jobs', body),
    );
    if (result.kind === 'conflict') {
      throw new UnprocessableEntityException(
        'Idempotency-Key was already used with a different request body',
      );
    }
    if (result.kind === 'replayed') {
      res.status(HttpStatus.OK).setHeader('Idempotent-Replayed', 'true');
    } else {
      res.status(HttpStatus.ACCEPTED);
    }
    res.setHeader('X-Correlation-Id', result.job.id);
    return toSubmitResponse(result.job);
  }

  @Get()
  list(
    @Query({ schema: listJobsQuerySchema }) query: ListJobsQuery,
  ): Promise<JobView[]> {
    return this.jobs.list(query.status, query.limit);
  }

  @Get(':id')
  async get(
    @Param('id') id: string,
    @Res({ passthrough: true }) res: Response,
  ): Promise<JobView> {
    const job = await this.jobs.get(id);
    if (!job) throw new NotFoundException(`Job ${id} not found`);
    res.setHeader('X-Correlation-Id', job.id);
    return job;
  }

  @Post(':id/cancel')
  @HttpCode(HttpStatus.OK)
  async cancel(@Param('id') id: string): Promise<JobView> {
    const result = await this.jobs.cancel(id);
    if (result === null) throw new NotFoundException(`Job ${id} not found`);
    if (result === 'terminal') {
      throw new ConflictException(`Job ${id} is already in a terminal state`);
    }
    return result;
  }

  @Post(':id/review')
  @HttpCode(HttpStatus.OK)
  async review(
    @Param('id') id: string,
    @Body({ schema: reviewDecisionSchema }) body: ReviewDecisionDto,
  ): Promise<JobView> {
    const result = await this.jobs.review(id, body);
    if (result === null) throw new NotFoundException(`Job ${id} not found`);
    if (result === 'not_waiting') {
      throw new ConflictException(`Job ${id} is not waiting for review`);
    }
    return result;
  }
}
