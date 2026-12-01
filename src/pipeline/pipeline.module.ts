import { Module } from '@nestjs/common';
import { QueueModule } from '../queue/queue.module.js';
import { StepStateMachine } from './step-state-machine.js';

@Module({
  imports: [QueueModule],
  providers: [StepStateMachine],
  exports: [StepStateMachine, QueueModule],
})
export class PipelineModule {}
