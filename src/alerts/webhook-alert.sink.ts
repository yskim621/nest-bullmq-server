import { Logger } from '@nestjs/common';
import { messageOf } from '../common/error-message.js';
import type { AlertSink, DeadLetterAlert } from './alert.types.js';
import { formatDeadLetterAlert } from './alert.types.js';

export class WebhookAlertSink implements AlertSink {
  private readonly logger = new Logger(WebhookAlertSink.name);

  constructor(private readonly url: string) {}

  async deadLetter(event: DeadLetterAlert): Promise<void> {
    const text = formatDeadLetterAlert(event);
    try {
      const res = await fetch(this.url, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ text }),
      });
      if (!res.ok) {
        this.logger.error(
          `alert webhook responded ${res.status} for job ${event.jobId}`,
        );
      }
    } catch (error) {
      this.logger.error(
        `alert webhook failed for job ${event.jobId}: ${messageOf(error)}`,
      );
    }
  }
}
