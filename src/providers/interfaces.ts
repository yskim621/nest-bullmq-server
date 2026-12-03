import { Prisma } from '../generated/prisma/client.js';
import { SimulateOptions } from '../jobs/jobs.schemas.js';

export const LLM_ANALYZER = Symbol('LLM_ANALYZER');
export const RENDER_PROVIDER = Symbol('RENDER_PROVIDER');
export const PUBLISH_PLATFORM = Symbol('PUBLISH_PLATFORM');
export const WEBHOOK_SENDER = Symbol('WEBHOOK_SENDER');
export const RENDER_CALLBACK_SINK = Symbol('RENDER_CALLBACK_SINK');

export interface LlmAnalyzer {
  analyze(
    input: { sourceUrl: string; title: string; correlationId: string },
    signal: AbortSignal,
  ): Promise<{ transcript: string; summary: string }>;
}

export type RenderStatus = 'succeeded' | 'failed' | 'unknown';

export type RenderResult =
  | { status: 'succeeded'; outputUrl: string }
  | { status: 'failed'; error: string }
  | { status: 'unknown' };

export interface RenderProvider {
  submit(
    input: {
      requestId: string;
      jobId: string;
      plan: Prisma.JsonValue | null;
      simulate: SimulateOptions | null;
      correlationId: string;
    },
    signal: AbortSignal,
  ): Promise<void>;
  getStatus(requestId: string): Promise<RenderResult>;
}

export interface PublishPlatform {
  readonly platform: string;
  publish(
    input: { jobId: string; title: string; correlationId: string },
    signal: AbortSignal,
  ): Promise<{ platformPostId: string }>;
}

export interface WebhookSender {
  send(
    input: { url: string; payload: unknown; correlationId: string },
    signal: AbortSignal,
  ): Promise<void>;
}

export type RenderCallbackPayload = {
  providerRequestId: string;
  status: 'succeeded' | 'failed';
  outputUrl?: string;
  error?: string;
};

export interface RenderCallbackSink {
  receive(payload: RenderCallbackPayload): Promise<unknown>;
}
