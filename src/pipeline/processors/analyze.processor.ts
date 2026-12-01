import { Processor } from '@nestjs/bullmq';
import { Inject } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { AppConfig, loadConfig } from '../../config/env.js';
import { StepName } from '../../generated/prisma/enums.js';
import { PrismaService } from '../../prisma/prisma.service.js';
import { LLM_ANALYZER } from '../../providers/interfaces.js';
import type { LlmAnalyzer } from '../../providers/interfaces.js';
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
  QUEUE_NAMES.ANALYZE,
  workerOptionsFor(StepName.ANALYZE, loadConfig(process.env)),
)
export class AnalyzeProcessor extends StepProcessorBase {
  readonly stepName = StepName.ANALYZE;

  constructor(
    prisma: PrismaService,
    stateMachine: StepStateMachine,
    dispatcher: StepDispatcher,
    config: ConfigService<AppConfig, true>,
    @Inject(LLM_ANALYZER) private readonly analyzer: LlmAnalyzer,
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
    const output = await this.analyzer.analyze(
      {
        sourceUrl: ctx.job.sourceUrl,
        title: ctx.job.title,
        correlationId: ctx.correlationId,
      },
      ctx.signal,
    );
    return {
      kind: 'completed',
      output,
      costCents: STEP_COST_CENTS[this.stepName],
    };
  }
}
