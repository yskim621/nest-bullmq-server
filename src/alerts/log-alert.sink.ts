import { Logger } from '@nestjs/common';
import type { AlertSink, DeadLetterAlert } from './alert.types.js';
import { formatDeadLetterAlert } from './alert.types.js';

export class LogAlertSink implements AlertSink {
  private readonly logger = new Logger(LogAlertSink.name);

  async deadLetter(event: DeadLetterAlert): Promise<void> {
    this.logger.warn(formatDeadLetterAlert(event));
  }
}
