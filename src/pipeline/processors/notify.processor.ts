import { Inject } from '@nestjs/common';
import { JobStatus, StepName } from '../../generated/prisma/enums.js';
import { WEBHOOK_SENDER } from '../../providers/interfaces.js';
import type { WebhookSender } from '../../providers/interfaces.js';
import {
  StepContext,
  StepOutcome,
  StepProcessorBase,
} from '../step-processor.base.js';
import { StepProcessor } from '../step-processor.decorator.js';
import { StepProcessorDeps } from '../step-processor.deps.js';

@StepProcessor(StepName.NOTIFY)
export class NotifyProcessor extends StepProcessorBase {
  readonly stepName = StepName.NOTIFY;

  constructor(
    deps: StepProcessorDeps,
    @Inject(WEBHOOK_SENDER) private readonly webhook: WebhookSender,
  ) {
    super(deps);
  }

  async run(ctx: StepContext): Promise<StepOutcome> {
    if (ctx.job.callbackUrl === null) {
      return { kind: 'completed', output: { skipped: true } };
    }
    await this.webhook.send(
      {
        url: ctx.job.callbackUrl,
        payload: { jobId: ctx.job.id, status: JobStatus.COMPLETED },
        correlationId: ctx.correlationId,
      },
      ctx.signal,
    );
    return { kind: 'completed', output: { notified: ctx.job.callbackUrl } };
  }
}
