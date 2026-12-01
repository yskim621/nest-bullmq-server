import { Injectable } from '@nestjs/common';
import type { LlmAnalyzer } from '../interfaces.js';

@Injectable()
export class StubLlmAnalyzer implements LlmAnalyzer {
  async analyze(input: {
    sourceUrl: string;
    title: string;
  }): Promise<{ transcript: string; summary: string }> {
    return {
      transcript: `stub transcript of ${input.title}`,
      summary: 'stub summary',
    };
  }
}
