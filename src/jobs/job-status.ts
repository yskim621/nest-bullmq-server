import { JobStatus, StepStatus } from '../generated/prisma/enums.js';

const ACTIVE_STEP_STATUSES: ReadonlySet<StepStatus> = new Set([
  StepStatus.RUNNING,
  StepStatus.WAITING_CALLBACK,
]);

export function deriveJobStatus(
  steps: ReadonlyArray<{ status: StepStatus }>,
  cancelled: boolean,
): JobStatus {
  if (steps.some((step) => step.status === StepStatus.DEAD_LETTER))
    return JobStatus.DEAD_LETTER;
  if (cancelled) return JobStatus.CANCELLED;
  if (
    steps.length > 0 &&
    steps.every((step) => step.status === StepStatus.COMPLETED)
  )
    return JobStatus.COMPLETED;
  if (steps.some((step) => step.status === StepStatus.WAITING_REVIEW))
    return JobStatus.WAITING_REVIEW;
  if (steps.some((step) => ACTIVE_STEP_STATUSES.has(step.status)))
    return JobStatus.RUNNING;
  return JobStatus.QUEUED;
}
