import { randomUUID } from 'node:crypto';
import { Injectable, Logger } from '@nestjs/common';
import type { PublishPlatform } from '../interfaces.js';

@Injectable()
export class StubPublishPlatform implements PublishPlatform {
  private readonly logger = new Logger(StubPublishPlatform.name);
  readonly platform = 'stub';

  async publish(input: {
    jobId: string;
    title: string;
    correlationId: string;
  }): Promise<{ platformPostId: string }> {
    this.logger.log(
      `[job=${input.correlationId}] stub publish of "${input.title}"`,
    );
    return { platformPostId: `post_${randomUUID()}` };
  }
}
