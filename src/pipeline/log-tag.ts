import { StepName } from '../generated/prisma/enums.js';

export function jobTag(ctx: {
  jobId: string;
  stepName?: StepName;
  epoch?: number;
  attempt?: number;
}): string {
  if (ctx.stepName === undefined) return `[job=${ctx.jobId}]`;
  const attempt = ctx.attempt === undefined ? '' : `/${ctx.attempt}`;
  return `[job=${ctx.jobId} step=${ctx.stepName}#${ctx.epoch}${attempt}]`;
}

export function callbackTag(providerRequestId: string): string {
  return `[cb=${providerRequestId}]`;
}
