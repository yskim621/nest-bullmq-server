import { Inject } from '@nestjs/common';
import { StepName } from '../../generated/prisma/enums.js';
import { PUBLISH_PLATFORM } from '../../providers/interfaces.js';
import type { PublishPlatform } from '../../providers/interfaces.js';
import {
  StepContext,
  StepOutcome,
  StepProcessorBase,
} from '../step-processor.base.js';
import { StepProcessor } from '../step-processor.decorator.js';
import { StepProcessorDeps } from '../step-processor.deps.js';

@StepProcessor(StepName.PUBLISH)
export class PublishProcessor extends StepProcessorBase {
  readonly stepName = StepName.PUBLISH;

  constructor(
    deps: StepProcessorDeps,
    @Inject(PUBLISH_PLATFORM) private readonly platform: PublishPlatform,
  ) {
    super(deps);
  }

  async run(ctx: StepContext): Promise<StepOutcome> {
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
    };
  }
}
