import { Processor } from '@nestjs/bullmq';
import { Inject } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { AppConfig, loadConfig } from '../../config/env.js';
import { StepName } from '../../generated/prisma/enums.js';
import { PrismaService } from '../../prisma/prisma.service.js';
import { PUBLISH_PLATFORM } from '../../providers/interfaces.js';
import type { PublishPlatform } from '../../providers/interfaces.js';
import { STEP_COST_CENTS } from '../../providers/costs.js';
import { applySimulation } from '../../providers/simulation.js';
import { QUEUE_NAMES } from '../../queue/queue.constants.js';
import { workerOptionsFor } from '../../queue/worker-options.js';
import { StepDispatcher } from '../step-dispatcher.js';
import {
  StepContext,
  StepOutcome,
  StepProcessorBase,
} from '../step-processor.base.js';
import { StepStateMachine } from '../step-state-machine.js';

@Processor(
  QUEUE_NAMES.PUBLISH,
  workerOptionsFor(StepName.PUBLISH, loadConfig(process.env)),
)
export class PublishProcessor extends StepProcessorBase {
  readonly stepName = StepName.PUBLISH;

  constructor(
    prisma: PrismaService,
    stateMachine: StepStateMachine,
    dispatcher: StepDispatcher,
    config: ConfigService<AppConfig, true>,
    @Inject(PUBLISH_PLATFORM) private readonly platform: PublishPlatform,
  ) {
    super(prisma, stateMachine, dispatcher, config);
  }

  async run(ctx: StepContext): Promise<StepOutcome> {
    await applySimulation(
      this.stepName,
      ctx.simulate,
      ctx.attemptsTotal,
      ctx.signal,
      ctx.job.id,
    );
    const { platformPostId } = await this.platform.publish(
      {
        jobId: ctx.job.id,
        title: ctx.job.title,
        correlationId: ctx.correlationId,
      },
      ctx.signal,
    );
    const post = await this.prisma.platformPost.upsert({
      where: {
        jobId_platform: { jobId: ctx.job.id, platform: this.platform.platform },
      },
      create: {
        jobId: ctx.job.id,
        platform: this.platform.platform,
        platformPostId,
      },
      update: {},
    });
    return {
      kind: 'completed',
      output: { platform: post.platform, platformPostId: post.platformPostId },
      costCents: STEP_COST_CENTS[this.stepName],
    };
  }
}
