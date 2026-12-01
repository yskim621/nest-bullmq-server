import { Processor } from '@nestjs/bullmq';
import { Inject } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Job, UnrecoverableError } from 'bullmq';
import { AppConfig, loadConfig } from '../../config/env.js';
import { StepName } from '../../generated/prisma/enums.js';
import { PrismaService } from '../../prisma/prisma.service.js';
import { RENDER_PROVIDER } from '../../providers/interfaces.js';
import type { RenderProvider } from '../../providers/interfaces.js';
import { applySimulation } from '../../providers/simulation.js';
import { JOB_NAMES, QUEUE_NAMES } from '../../queue/queue.constants.js';
import { workerOptionsFor } from '../../queue/worker-options.js';
import { StepDispatcher } from '../step-dispatcher.js';
import {
  StepContext,
  StepJobData,
  StepOutcome,
  StepProcessorBase,
} from '../step-processor.base.js';
import { StepStateMachine } from '../step-state-machine.js';

@Processor(
  QUEUE_NAMES.RENDER,
  workerOptionsFor(StepName.RENDER, loadConfig(process.env)),
)
export class RenderProcessor extends StepProcessorBase {
  readonly stepName = StepName.RENDER;

  constructor(
    prisma: PrismaService,
    stateMachine: StepStateMachine,
    dispatcher: StepDispatcher,
    config: ConfigService<AppConfig, true>,
    @Inject(RENDER_PROVIDER) private readonly renderer: RenderProvider,
  ) {
    super(prisma, stateMachine, dispatcher, config);
  }

  override async process(job: Job<StepJobData>): Promise<void> {
    if (job.name === JOB_NAMES.APPLY_CALLBACK) {
      throw new UnrecoverableError('apply-callback not implemented');
    }
    return super.process(job);
  }

  async run(ctx: StepContext): Promise<StepOutcome> {
    await applySimulation(
      this.stepName,
      ctx.simulate,
      ctx.attemptsTotal,
      ctx.signal,
    );
    const plan = await this.prisma.videoJobStep.findUnique({
      where: { jobId_name: { jobId: ctx.job.id, name: StepName.PLAN } },
      select: { output: true },
    });
    const { requestId } = await this.renderer.submit(
      { jobId: ctx.job.id, plan: plan?.output ?? null, simulate: ctx.simulate },
      ctx.signal,
    );
    return { kind: 'waiting_callback', externalRequestId: requestId };
  }
}
