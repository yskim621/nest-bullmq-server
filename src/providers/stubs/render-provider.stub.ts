import { Inject, Injectable, Logger } from '@nestjs/common';
import { Prisma } from '../../generated/prisma/client.js';
import { SimulateOptions } from '../../jobs/jobs.schemas.js';
import { RENDER_CALLBACK_SINK } from '../interfaces.js';
import type {
  RenderCallbackSink,
  RenderProvider,
  RenderStatus,
} from '../interfaces.js';

const AUTO_CALLBACK_DELAY_MS = 200;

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
            outputUrl: `https://render.stub/${requestId}.mp4`,
          })
          .catch((error: unknown) =>
            this.logger.error(
              `auto callback for ${requestId} failed: ${error instanceof Error ? error.message : String(error)}`,
            ),
          );
      }, AUTO_CALLBACK_DELAY_MS);
    }
  }

  async getStatus(requestId: string): Promise<RenderStatus> {
    return this.statuses.get(requestId) ?? 'unknown';
  }
}
