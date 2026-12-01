import { randomUUID } from 'node:crypto';
import { Injectable } from '@nestjs/common';
import type { PublishPlatform } from '../interfaces.js';

@Injectable()
export class StubPublishPlatform implements PublishPlatform {
  readonly platform = 'stub';

  async publish(): Promise<{ platformPostId: string }> {
    return { platformPostId: `post_${randomUUID()}` };
  }
}
