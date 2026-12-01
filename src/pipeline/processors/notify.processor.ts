import { Processor } from '@nestjs/bullmq';
import { Inject } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { AppConfig, loadConfig } from '../../config/env.js';
import { JobStatus, StepName } from '../../generated/prisma/enums.js';
import { PrismaService } from '../../prisma/prisma.service.js';
import { WEBHOOK_SENDER } from '../../providers/interfaces.js';
import type { WebhookSender } from '../../providers/interfaces.js';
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
  QUEUE_NAMES.NOTIFY,
  workerOptionsFor(StepName.NOTIFY, loadConfig(process.env)),
)
export class NotifyProcessor extends StepProcessorBase {
  readonly stepName = StepName.NOTIFY;

  constructor(
    prisma: PrismaService,
    stateMachine: StepStateMachine,
    dispatcher: StepDispatcher,
    config: ConfigService<AppConfig, true>,
    @Inject(WEBHOOK_SENDER) private readonly webhook: WebhookSender,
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
    if (ctx.job.callbackUrl === null) {
      return {
        kind: 'completed',
        output: { skipped: true },
        costCents: STEP_COST_CENTS[this.stepName],
      };
    }
    await this.webhook.send(
      {
        url: ctx.job.callbackUrl,
        payload: { jobId: ctx.job.id, status: JobStatus.COMPLETED },
        correlationId: ctx.correlationId,
      },
      ctx.signal,
    );
    return {
      kind: 'completed',
      output: { notified: ctx.job.callbackUrl },
      costCents: STEP_COST_CENTS[this.stepName],
    };
  }
}
