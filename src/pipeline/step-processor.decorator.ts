import { Processor } from '@nestjs/bullmq';
import { loadConfig } from '../config/env.js';
import { StepName } from '../generated/prisma/enums.js';
import { workerOptionsFor } from '../queue/worker-options.js';
import { queueNameOf } from './step-order.js';

export function StepProcessor(step: StepName): ClassDecorator {
  return Processor(
    queueNameOf(step),
    workerOptionsFor(step, loadConfig(process.env)),
  );
}
