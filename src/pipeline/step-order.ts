import { StepName } from '../generated/prisma/enums.js';
import { QUEUE_NAMES, QueueName } from '../queue/queue.constants.js';

export const STEP_ORDER: readonly StepName[] = [
  StepName.ANALYZE,
  StepName.PLAN,
  StepName.REVIEW,
  StepName.RENDER,
  StepName.PUBLISH,
  StepName.NOTIFY,
];

export function nextStep(name: StepName): StepName | null {
  const index = STEP_ORDER.indexOf(name);
  return index >= 0 && index + 1 < STEP_ORDER.length
    ? STEP_ORDER[index + 1]
    : null;
}

export function queueNameOf(name: StepName): QueueName {
  return QUEUE_NAMES[name];
}
