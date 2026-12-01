import { Injectable, Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { AppConfig } from '../config/env.js';
import { StepName } from '../generated/prisma/enums.js';
import { buildCallbackJobId } from '../pipeline/job-id.js';
import { callbackTag, jobTag } from '../pipeline/log-tag.js';
import { StepDispatcher } from '../pipeline/step-dispatcher.js';
import { StepStateMachine } from '../pipeline/step-state-machine.js';
import { isUniqueViolation } from '../prisma/prisma-errors.js';
import { PrismaService } from '../prisma/prisma.service.js';
import type {
  RenderCallbackPayload,
  RenderCallbackSink,
} from '../providers/interfaces.js';
import { JOB_NAMES } from '../queue/queue.constants.js';
import { renderCallbackSchema } from './callbacks.schemas.js';

export type ReceiveResult = { accepted: true; duplicate: boolean };
export type ApplyResult = 'applied' | 'duplicate' | 'retry';

@Injectable()
export class CallbackService implements RenderCallbackSink {
  private readonly logger = new Logger(CallbackService.name);

  constructor(
    private readonly prisma: PrismaService,
    private readonly stateMachine: StepStateMachine,
    private readonly dispatcher: StepDispatcher,
    private readonly config: ConfigService<AppConfig, true>,
  ) {}

  async receive(payload: RenderCallbackPayload): Promise<ReceiveResult> {
    const duplicate = await this.record(payload);
    if (!duplicate) await this.enqueueApply(payload.providerRequestId);
    return { accepted: true, duplicate };
  }

  async apply(providerRequestId: string): Promise<ApplyResult> {
    const event = await this.prisma.callbackEvent.findUnique({
      where: { providerRequestId },
    });
    if (!event) return 'retry';
    const callback = renderCallbackSchema.parse(event.payload);
    const result = await this.stateMachine.applyCallback(providerRequestId, {
      status: callback.status,
      outputUrl: callback.outputUrl,
      error: callback.error,
    });
    if (result.result !== 'applied') {
      if (result.result === 'not_found') return 'retry';
      this.logger.log(
        `${callbackTag(providerRequestId)} ignored: step is no longer waiting`,
      );
      return 'duplicate';
    }
    await this.prisma.callbackEvent.update({
      where: { providerRequestId },
      data: { appliedAt: new Date() },
    });
    if (result.next) {
      this.logger.log(
        `${jobTag({ jobId: result.next.jobId })} callback ${providerRequestId} applied (${callback.status}); next step ${result.next.name}`,
      );
      await this.dispatcher.enqueueStep(result.next, result.next.priority);
    } else {
      this.logger.log(
        `${callbackTag(providerRequestId)} applied (${callback.status}); no next step`,
      );
    }
    return 'applied';
  }

  private async record(payload: RenderCallbackPayload): Promise<boolean> {
    try {
      await this.prisma.callbackEvent.create({
        data: { providerRequestId: payload.providerRequestId, payload },
      });
      return false;
    } catch (error) {
      if (!isUniqueViolation(error)) throw error;
      return true;
    }
  }

  private async enqueueApply(providerRequestId: string): Promise<void> {
    const jobId = buildCallbackJobId(providerRequestId);
    try {
      await this.dispatcher.queueOf(StepName.RENDER).add(
        JOB_NAMES.APPLY_CALLBACK,
        { providerRequestId },
        {
          jobId,
          attempts: this.config.get('ATTEMPTS_RENDER', { infer: true }),
          backoff: { type: 'custom' },
        },
      );
    } catch (error) {
      this.logger.warn(
        `${callbackTag(providerRequestId)} enqueue failed for ${jobId}: ${error instanceof Error ? error.message : String(error)}`,
      );
    }
  }
}
