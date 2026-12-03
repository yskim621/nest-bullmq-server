import { Inject } from '@nestjs/common';
import { Job, UnrecoverableError } from 'bullmq';
import { CallbackService } from '../../callbacks/callbacks.service.js';
import { StepName } from '../../generated/prisma/enums.js';
import { RENDER_PROVIDER } from '../../providers/interfaces.js';
import type { RenderProvider } from '../../providers/interfaces.js';
import { JOB_NAMES } from '../../queue/queue.constants.js';
import { TransientError } from '../errors.js';
import { buildStepJobId } from '../job-id.js';
import {
  StepContext,
  StepJobData,
  StepOutcome,
  StepProcessorBase,
} from '../step-processor.base.js';
import { StepProcessor } from '../step-processor.decorator.js';
import { StepProcessorDeps } from '../step-processor.deps.js';

export type ApplyCallbackJobData = { providerRequestId: string };

export type RenderJob = Pick<
  Job<StepJobData | ApplyCallbackJobData>,
  'name' | 'data' | 'opts' | 'moveToDelayed'
>;

@StepProcessor(StepName.RENDER)
export class RenderProcessor extends StepProcessorBase {
  readonly stepName = StepName.RENDER;

  constructor(
    deps: StepProcessorDeps,
    @Inject(RENDER_PROVIDER) private readonly renderer: RenderProvider,
    private readonly callbacks: CallbackService,
  ) {
    super(deps);
  }

  override async process(job: RenderJob, token?: string): Promise<void> {
    const { name, data, opts } = job;
    if (name === JOB_NAMES.APPLY_CALLBACK) {
      if (!('providerRequestId' in data)) {
        throw new UnrecoverableError(
          `apply-callback job ${opts.jobId} has no providerRequestId`,
        );
      }
      const result = await this.callbacks.apply(data.providerRequestId);
      if (result === 'retry') {
        throw new TransientError('callback target not ready');
      }
      return;
    }
    if (!('stepId' in data)) {
      throw new UnrecoverableError(`step job ${opts.jobId} has no stepId`);
    }
    return this.processStep(
      { name, data, opts, moveToDelayed: job.moveToDelayed.bind(job) },
      token,
    );
  }

  async run(ctx: StepContext): Promise<StepOutcome> {
    const plan = await this.prisma.videoJobStep.findUnique({
      where: { jobId_name: { jobId: ctx.job.id, name: StepName.PLAN } },
      select: { output: true },
    });
    const requestId = buildStepJobId(ctx.step.id, ctx.step.epoch);
    const input = {
      requestId,
      jobId: ctx.job.id,
      plan: plan?.output ?? null,
      simulate: ctx.simulate,
      correlationId: ctx.correlationId,
    };
    return {
      kind: 'waiting_callback',
      externalRequestId: requestId,
      afterCommit: (signal) => this.renderer.submit(input, signal),
    };
  }
}
