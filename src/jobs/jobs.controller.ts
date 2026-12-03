import {
  Body,
  Controller,
  Get,
  HttpCode,
  HttpStatus,
  Param,
  Post,
  Query,
  Res,
  StandardSchemaValidationPipe,
  UsePipes,
} from '@nestjs/common';
import type { Response } from 'express';
import { IdempotencyKey } from '../common/http/idempotency-key.decorator.js';
import { JobView } from './job-view.js';
import type {
  CreateJobDto,
  ListJobsQuery,
  ReviewDecisionDto,
} from './jobs.schemas.js';
import {
  createJobSchema,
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
    @IdempotencyKey() idempotencyKey: string,
    @Body({ schema: createJobSchema }) body: CreateJobDto,
    @Res({ passthrough: true }) res: Response,
  ): Promise<SubmitResponse> {
    const result = await this.jobs.submit(
      idempotencyKey,
      body,
      requestFingerprint('POST', '/jobs', body),
    );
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
    res.setHeader('X-Correlation-Id', job.id);
    return job;
  }

  @Post(':id/cancel')
  @HttpCode(HttpStatus.OK)
  cancel(@Param('id') id: string): Promise<JobView> {
    return this.jobs.cancel(id);
  }

  @Post(':id/review')
  @HttpCode(HttpStatus.OK)
  review(
    @Param('id') id: string,
    @Body({ schema: reviewDecisionSchema }) body: ReviewDecisionDto,
  ): Promise<JobView> {
    return this.jobs.review(id, body);
  }
}
