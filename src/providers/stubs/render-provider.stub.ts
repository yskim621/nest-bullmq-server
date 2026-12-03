import { Inject, Injectable, Logger } from '@nestjs/common';
import { messageOf } from '../../common/error-message.js';
import { Prisma } from '../../generated/prisma/client.js';
import { SimulateOptions } from '../../jobs/jobs.schemas.js';
import { RENDER_CALLBACK_SINK } from '../interfaces.js';
import type {
  RenderCallbackSink,
  RenderProvider,
  RenderResult,
  RenderStatus,
} from '../interfaces.js';

const AUTO_CALLBACK_DELAY_MS = 200;

function outputUrlOf(requestId: string): string {
  return `https://render.stub/${requestId}.mp4`;
}

@Injectable()
export class StubRenderProvider implements RenderProvider {
  private readonly logger = new Logger(StubRenderProvider.name);
  private readonly statuses = new Map<string, RenderStatus>();

  constructor(
    @Inject(RENDER_CALLBACK_SINK) private readonly sink: RenderCallbackSink,
  ) {}

  async submit(input: {
    requestId: string;
    jobId: string;
    plan: Prisma.JsonValue | null;
    simulate: SimulateOptions | null;
    correlationId: string;
  }): Promise<void> {
    const { requestId } = input;
    if (this.statuses.has(requestId)) {
      this.logger.log(
        `[job=${input.correlationId}] stub render ${requestId} already submitted; ignoring duplicate`,
      );
      return;
    }
    this.logger.log(
      `[job=${input.correlationId}] stub render ${requestId} submitted`,
    );
    this.statuses.set(requestId, input.simulate?.renderStatus ?? 'unknown');
    if ((input.simulate?.renderCallback ?? 'auto') === 'auto') {
      setTimeout(() => {
        this.sink
          .receive({
            providerRequestId: requestId,
            status: 'succeeded',
            outputUrl: outputUrlOf(requestId),
          })
          .catch((error: unknown) =>
            this.logger.error(
              `auto callback for ${requestId} failed: ${messageOf(error)}`,
            ),
          );
      }, AUTO_CALLBACK_DELAY_MS);
    }
  }

  async getStatus(requestId: string): Promise<RenderResult> {
    const status = this.statuses.get(requestId) ?? 'unknown';
    switch (status) {
      case 'succeeded':
        return { status, outputUrl: outputUrlOf(requestId) };
      case 'failed':
        return { status, error: 'provider reported failure' };
      case 'unknown':
        return { status };
    }
  }
}
