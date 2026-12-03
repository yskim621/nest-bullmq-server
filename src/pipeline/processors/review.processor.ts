import { StepName } from '../../generated/prisma/enums.js';
import {
  StepContext,
  StepOutcome,
  StepProcessorBase,
} from '../step-processor.base.js';
import { StepProcessor } from '../step-processor.decorator.js';

@StepProcessor(StepName.REVIEW)
export class ReviewProcessor extends StepProcessorBase {
  readonly stepName = StepName.REVIEW;

  async run(ctx: StepContext): Promise<StepOutcome> {
    if (ctx.job.reviewRequired) return { kind: 'waiting_review' };
    return { kind: 'completed', output: { skipped: true } };
  }
}
