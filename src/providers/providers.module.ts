import { Module } from '@nestjs/common';
import { CallbackService } from '../callbacks/callbacks.service.js';
import { CallbacksModule } from '../callbacks/callbacks.module.js';
import {
  LLM_ANALYZER,
  PUBLISH_PLATFORM,
  RENDER_CALLBACK_SINK,
  RENDER_PROVIDER,
  WEBHOOK_SENDER,
} from './interfaces.js';
import { StubLlmAnalyzer } from './stubs/llm-analyzer.stub.js';
import { StubPublishPlatform } from './stubs/publish-platform.stub.js';
import { StubRenderProvider } from './stubs/render-provider.stub.js';
import { StubWebhookSender } from './stubs/webhook-sender.stub.js';

@Module({
  imports: [CallbacksModule],
  providers: [
    { provide: LLM_ANALYZER, useClass: StubLlmAnalyzer },
    { provide: RENDER_PROVIDER, useClass: StubRenderProvider },
    { provide: PUBLISH_PLATFORM, useClass: StubPublishPlatform },
    { provide: WEBHOOK_SENDER, useClass: StubWebhookSender },
    { provide: RENDER_CALLBACK_SINK, useExisting: CallbackService },
  ],
  exports: [
    LLM_ANALYZER,
    RENDER_PROVIDER,
    PUBLISH_PLATFORM,
    WEBHOOK_SENDER,
    RENDER_CALLBACK_SINK,
  ],
})
export class ProvidersModule {}
