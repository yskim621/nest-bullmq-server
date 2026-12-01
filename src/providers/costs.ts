import { StepName } from '../generated/prisma/enums.js';

export const STEP_COST_CENTS: Record<StepName, number> = {
  ANALYZE: 5,
  PLAN: 1,
  REVIEW: 0,
  RENDER: 20,
  PUBLISH: 2,
  NOTIFY: 0,
};
