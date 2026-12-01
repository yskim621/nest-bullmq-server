import { FailureClass, StepName } from '../generated/prisma/enums.js';

export const ALERT_SINK = Symbol('ALERT_SINK');

export type DeadLetterAlert = {
  jobId: string;
  tenantId: string;
  stepId: string;
  stepName: StepName;
  epoch: number;
  attempt: number;
  failureClass: FailureClass;
  error: string;
  at: Date;
};

export interface AlertSink {
  deadLetter(event: DeadLetterAlert): Promise<void>;
}

export function formatDeadLetterAlert(event: DeadLetterAlert): string {
  return `[DEAD_LETTER] job=${event.jobId} tenant=${event.tenantId} step=${event.stepName}#${event.epoch}/${event.attempt} ${event.failureClass}: ${event.error}`;
}
