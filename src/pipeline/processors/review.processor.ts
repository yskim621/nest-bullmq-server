import { Processor } from '@nestjs/bullmq';
import { loadConfig } from '../../config/env.js';
import { StepName } from '../../generated/prisma/enums.js';
import { STEP_COST_CENTS } from '../../providers/costs.js';
import { applySimulation } from '../../providers/simulation.js';
import { QUEUE_NAMES } from '../../queue/queue.constants.js';
import { workerOptionsFor } from '../../queue/worker-options.js';
import {
  StepContext,
  StepOutcome,
  StepProcessorBase,
} from '../step-processor.base.js';

@Processor(
  QUEUE_NAMES.REVIEW,
  workerOptionsFor(StepName.REVIEW, loadConfig(process.env)),
)
export class ReviewProcessor extends StepProcessorBase {
  readonly stepName = StepName.REVIEW;

  async run(ctx: StepContext): Promise<StepOutcome> {
    await applySimulation(
      this.stepName,
      ctx.simulate,
      ctx.attemptsTotal,
      ctx.signal,
      ctx.job.id,
    );
    if (ctx.job.reviewRequired) return { kind: 'waiting_review' };
    return {
      kind: 'completed',
      output: { skipped: true },
      costCents: STEP_COST_CENTS[this.stepName],
    };
  }
}
