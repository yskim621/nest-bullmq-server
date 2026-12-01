import { Global, Module } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { AppConfig } from '../config/env.js';
import { ALERT_SINK } from './alert.types.js';
import type { AlertSink } from './alert.types.js';
import { LogAlertSink } from './log-alert.sink.js';
import { WebhookAlertSink } from './webhook-alert.sink.js';

@Global()
@Module({
  providers: [
    {
      provide: ALERT_SINK,
      inject: [ConfigService],
      useFactory: (config: ConfigService<AppConfig, true>): AlertSink => {
        const url = config.get('ALERT_WEBHOOK_URL', { infer: true });
        return url ? new WebhookAlertSink(url) : new LogAlertSink();
      },
    },
  ],
  exports: [ALERT_SINK],
})
export class AlertsModule {}
