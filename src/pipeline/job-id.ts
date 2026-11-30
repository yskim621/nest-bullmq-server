const STEP_JOB_ID = /^(.+):(\d+)$/;

export function buildStepJobId(stepId: string, epoch: number): string {
  return `${stepId}:${epoch}`;
}

export function parseStepJobId(
  jobId: string,
): { stepId: string; epoch: number } | null {
  const match = STEP_JOB_ID.exec(jobId);
  if (!match || match[1].includes(':')) return null;
  return { stepId: match[1], epoch: Number(match[2]) };
}

export function buildCallbackJobId(providerRequestId: string): string {
  return `cb:${providerRequestId}`;
}
