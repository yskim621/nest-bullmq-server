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

const STUB_SCENES = 3;

@Processor(
  QUEUE_NAMES.PLAN,
  workerOptionsFor(StepName.PLAN, loadConfig(process.env)),
)
export class PlanProcessor extends StepProcessorBase {
  readonly stepName = StepName.PLAN;

  async run(ctx: StepContext): Promise<StepOutcome> {
    await applySimulation(
      this.stepName,
      ctx.simulate,
      ctx.attemptsTotal,
      ctx.signal,
      ctx.job.id,
    );
    return {
      kind: 'completed',
      output: { scenes: STUB_SCENES },
      costCents: STEP_COST_CENTS[this.stepName],
    };
  }
}
