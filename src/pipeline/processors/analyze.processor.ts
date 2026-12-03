import { Inject } from '@nestjs/common';
import { StepName } from '../../generated/prisma/enums.js';
import { LLM_ANALYZER } from '../../providers/interfaces.js';
import type { LlmAnalyzer } from '../../providers/interfaces.js';
import {
  StepContext,
  StepOutcome,
  StepProcessorBase,
} from '../step-processor.base.js';
import { StepProcessor } from '../step-processor.decorator.js';
import { StepProcessorDeps } from '../step-processor.deps.js';

@StepProcessor(StepName.ANALYZE)
export class AnalyzeProcessor extends StepProcessorBase {
  readonly stepName = StepName.ANALYZE;

  constructor(
    deps: StepProcessorDeps,
    @Inject(LLM_ANALYZER) private readonly analyzer: LlmAnalyzer,
  ) {
    super(deps);
  }

  async run(ctx: StepContext): Promise<StepOutcome> {
    const output = await this.analyzer.analyze(
      {
        sourceUrl: ctx.job.sourceUrl,
        title: ctx.job.title,
        correlationId: ctx.correlationId,
      },
      ctx.signal,
    );
    return { kind: 'completed', output };
  }
}
