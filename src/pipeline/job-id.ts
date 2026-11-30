const STEP_JOB_ID = /^(.+)_(\d+)$/;

export function buildStepJobId(stepId: string, epoch: number): string {
  return `${stepId}_${epoch}`;
}

export function parseStepJobId(
  jobId: string,
): { stepId: string; epoch: number } | null {
  const match = STEP_JOB_ID.exec(jobId);
  if (!match) return null;
  return { stepId: match[1], epoch: Number(match[2]) };
}

export function buildCallbackJobId(providerRequestId: string): string {
  return `cb_${providerRequestId}`;
}
