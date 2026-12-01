import {
  StepAttempt,
  VideoJob,
  VideoJobStep,
} from '../generated/prisma/client.js';
import {
  AttemptOutcome,
  FailureClass,
  JobStatus,
  StepName,
  StepStatus,
} from '../generated/prisma/enums.js';

export type StepView = {
  id: string;
  name: StepName;
  status: StepStatus;
  attempt: number;
  maxAttempts: number;
  epoch: number;
  failureClass: FailureClass | null;
  lastError: string | null;
  externalRequestId: string | null;
  startedAt: Date | null;
  finishedAt: Date | null;
};

export type JobView = {
  id: string;
  status: JobStatus;
  currentStep: StepName | null;
  priority: number;
  title: string;
  sourceUrl: string;
  callbackUrl: string | null;
  tenantId: string;
  reviewRequired: boolean;
  createdAt: Date;
  completedAt: Date | null;
  steps: StepView[];
  attempts: { total: number; lastOutcome: AttemptOutcome | null };
  costCents: number;
};

export type DeadLetterView = {
  stepId: string;
  jobId: string;
  stepName: StepName;
  attempt: number;
  epoch: number;
  failureClass: FailureClass | null;
  lastError: string | null;
  title: string;
  updatedAt: Date;
};

export function toStepView(step: VideoJobStep): StepView {
  return {
    id: step.id,
    name: step.name,
    status: step.status,
    attempt: step.attempt,
    maxAttempts: step.maxAttempts,
    epoch: step.epoch,
    failureClass: step.failureClass,
    lastError: step.lastError,
    externalRequestId: step.externalRequestId,
    startedAt: step.startedAt,
    finishedAt: step.finishedAt,
  };
}

export function toJobView(
  job: VideoJob & { steps: VideoJobStep[] },
  attempts: StepAttempt[],
): JobView {
  return {
    id: job.id,
    status: job.status,
    currentStep: job.currentStep,
    priority: job.priority,
    title: job.title,
    sourceUrl: job.sourceUrl,
    callbackUrl: job.callbackUrl,
    tenantId: job.tenantId,
    reviewRequired: job.reviewRequired,
    createdAt: job.createdAt,
    completedAt: job.completedAt,
    steps: job.steps.map(toStepView),
    attempts: {
      total: attempts.length,
      lastOutcome: attempts[0]?.outcome ?? null,
    },
    costCents: attempts.reduce((sum, attempt) => sum + attempt.costCents, 0),
  };
}

export function toDeadLetterView(
  step: VideoJobStep & { job: { title: string } },
): DeadLetterView {
  return {
    stepId: step.id,
    jobId: step.jobId,
    stepName: step.name,
    attempt: step.attempt,
    epoch: step.epoch,
    failureClass: step.failureClass,
    lastError: step.lastError,
    title: step.job.title,
    updatedAt: step.updatedAt,
  };
}
