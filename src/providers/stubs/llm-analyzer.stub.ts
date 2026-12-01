import { Injectable, Logger } from '@nestjs/common';
import type { LlmAnalyzer } from '../interfaces.js';

@Injectable()
export class StubLlmAnalyzer implements LlmAnalyzer {
  private readonly logger = new Logger(StubLlmAnalyzer.name);

  async analyze(input: {
    sourceUrl: string;
    title: string;
    correlationId: string;
  }): Promise<{ transcript: string; summary: string }> {
    this.logger.log(
      `[job=${input.correlationId}] stub analyze of ${input.sourceUrl}`,
    );
    return {
      transcript: `stub transcript of ${input.title}`,
      summary: 'stub summary',
    };
  }
}
