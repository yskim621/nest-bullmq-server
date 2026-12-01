import { InjectQueue } from '@nestjs/bullmq';
import { Injectable, Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Queue } from 'bullmq';
import { AppConfig } from '../config/env.js';
import { StepName } from '../generated/prisma/enums.js';
import { JOB_NAMES, QUEUE_NAMES } from '../queue/queue.constants.js';
import { buildStepJobId } from './job-id.js';

export interface StepRef {
  id: string;
  jobId: string;
  name: StepName;
  epoch: number;
}

@Injectable()
export class StepDispatcher {
  private readonly logger = new Logger(StepDispatcher.name);
  private readonly queues: Record<StepName, Queue>;

  constructor(
    @InjectQueue(QUEUE_NAMES.ANALYZE) analyze: Queue,
    @InjectQueue(QUEUE_NAMES.PLAN) plan: Queue,
    @InjectQueue(QUEUE_NAMES.REVIEW) review: Queue,
    @InjectQueue(QUEUE_NAMES.RENDER) render: Queue,
    @InjectQueue(QUEUE_NAMES.PUBLISH) publish: Queue,
    @InjectQueue(QUEUE_NAMES.NOTIFY) notify: Queue,
    private readonly config: ConfigService<AppConfig, true>,
  ) {
    this.queues = {
      [StepName.ANALYZE]: analyze,
      [StepName.PLAN]: plan,
      [StepName.REVIEW]: review,
      [StepName.RENDER]: render,
      [StepName.PUBLISH]: publish,
      [StepName.NOTIFY]: notify,
    };
  }

  queueOf(name: StepName): Queue {
    return this.queues[name];
  }

  async enqueueStep(step: StepRef, priority: number): Promise<void> {
    const jobId = buildStepJobId(step.id, step.epoch);
    try {
      await this.queueOf(step.name).add(
        JOB_NAMES.STEP,
        { stepId: step.id, jobId: step.jobId },
        {
          jobId,
          priority,
          attempts: this.config.get(`ATTEMPTS_${step.name}`, { infer: true }),
          backoff: { type: 'custom' },
        },
      );
    } catch (error) {
      this.logger.warn(`enqueue failed for ${jobId}: ${error instanceof Error ? error.message : String(error)}`);
    }
  }

  async removeStepJob(step: StepRef): Promise<boolean> {
    const jobId = buildStepJobId(step.id, step.epoch);
    try {
      const job = await this.queueOf(step.name).getJob(jobId);
      if (!job) return false;
      await job.remove();
      return true;
    } catch {
      return false;
    }
  }
}
