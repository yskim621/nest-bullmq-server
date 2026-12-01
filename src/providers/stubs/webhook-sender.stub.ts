import { Injectable, Logger } from '@nestjs/common';
import type { WebhookSender } from '../interfaces.js';

@Injectable()
export class StubWebhookSender implements WebhookSender {
  private readonly logger = new Logger(StubWebhookSender.name);

  async send(url: string, payload: unknown): Promise<void> {
    this.logger.log(`stub webhook to ${url}: ${JSON.stringify(payload)}`);
  }
}
