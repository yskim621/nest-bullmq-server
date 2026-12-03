import { DynamicModule, Module } from '@nestjs/common';
import { CallbacksModule } from '../callbacks/callbacks.module.js';
import { ProvidersModule } from '../providers/providers.module.js';
import { QueueModule } from '../queue/queue.module.js';
import { AnalyzeProcessor } from './processors/analyze.processor.js';
import { NotifyProcessor } from './processors/notify.processor.js';
import { PlanProcessor } from './processors/plan.processor.js';
import { PublishProcessor } from './processors/publish.processor.js';
import { RenderProcessor } from './processors/render.processor.js';
import { ReviewProcessor } from './processors/review.processor.js';
import { StepProcessorDeps } from './step-processor.deps.js';
import { StepStateMachine } from './step-state-machine.js';

const STEP_PROCESSORS = [
  AnalyzeProcessor,
  PlanProcessor,
  ReviewProcessor,
  RenderProcessor,
  PublishProcessor,
  NotifyProcessor,
];

@Module({})
export class PipelineModule {
  static forRoot(options: { workers: boolean }): DynamicModule {
    return {
      module: PipelineModule,
      global: true,
      imports: [QueueModule, ProvidersModule, CallbacksModule],
      providers: [
        StepStateMachine,
        ...(options.workers ? [StepProcessorDeps, ...STEP_PROCESSORS] : []),
      ],
      exports: [StepStateMachine, QueueModule],
    };
  }
}
