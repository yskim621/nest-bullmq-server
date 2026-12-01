import { StepStatus } from '../generated/prisma/enums.js';

export const NON_TERMINAL_STEP_STATUSES: readonly StepStatus[] = [
  StepStatus.PENDING,
  StepStatus.QUEUED,
  StepStatus.RUNNING,
  StepStatus.WAITING_CALLBACK,
  StepStatus.WAITING_REVIEW,
];

const ALLOWED: ReadonlyArray<readonly [StepStatus, StepStatus]> = [
  [StepStatus.PENDING, StepStatus.QUEUED],
  [StepStatus.QUEUED, StepStatus.RUNNING],
  [StepStatus.RUNNING, StepStatus.COMPLETED],
  [StepStatus.RUNNING, StepStatus.WAITING_CALLBACK],
  [StepStatus.RUNNING, StepStatus.WAITING_REVIEW],
  [StepStatus.RUNNING, StepStatus.QUEUED],
  [StepStatus.RUNNING, StepStatus.DEAD_LETTER],
  [StepStatus.WAITING_CALLBACK, StepStatus.COMPLETED],
  [StepStatus.WAITING_CALLBACK, StepStatus.QUEUED],
  [StepStatus.WAITING_CALLBACK, StepStatus.DEAD_LETTER],
  [StepStatus.WAITING_REVIEW, StepStatus.COMPLETED],
  [StepStatus.DEAD_LETTER, StepStatus.QUEUED],
  ...NON_TERMINAL_STEP_STATUSES.map(
    (from) => [from, StepStatus.CANCELLED] as const,
  ),
];

export function isTransitionAllowed(from: StepStatus, to: StepStatus): boolean {
  return ALLOWED.some(([f, t]) => f === from && t === to);
}
