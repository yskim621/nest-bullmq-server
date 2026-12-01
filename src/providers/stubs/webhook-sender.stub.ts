import { Injectable, Logger } from '@nestjs/common';
import type { WebhookSender } from '../interfaces.js';

@Injectable()
export class StubWebhookSender implements WebhookSender {
  private readonly logger = new Logger(StubWebhookSender.name);

  async send(input: {
    url: string;
    payload: unknown;
    correlationId: string;
  }): Promise<void> {
    this.logger.log(
      `[job=${input.correlationId}] stub webhook to ${input.url}: ${JSON.stringify(input.payload)}`,
    );
  }
}
