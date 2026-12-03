import { StepName } from '../../generated/prisma/enums.js';
import {
  StepContext,
  StepOutcome,
  StepProcessorBase,
} from '../step-processor.base.js';
import { StepProcessor } from '../step-processor.decorator.js';

const STUB_SCENES = 3;

@StepProcessor(StepName.PLAN)
export class PlanProcessor extends StepProcessorBase {
  readonly stepName = StepName.PLAN;

  async run(_ctx: StepContext): Promise<StepOutcome> {
    return { kind: 'completed', output: { scenes: STUB_SCENES } };
  }
}
