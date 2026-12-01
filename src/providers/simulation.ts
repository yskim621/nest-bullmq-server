import { StepName } from '../generated/prisma/enums.js';
import { SimulateOptions } from '../jobs/jobs.schemas.js';
import {
  HangError,
  PermanentError,
  TransientError,
} from '../pipeline/errors.js';

type SimulatedStepKey =
  | 'analyze'
  | 'plan'
  | 'review'
  | 'render'
  | 'publish'
  | 'notify';

const SIMULATE_KEY: Record<StepName, SimulatedStepKey> = {
  [StepName.ANALYZE]: 'analyze',
  [StepName.PLAN]: 'plan',
  [StepName.REVIEW]: 'review',
  [StepName.RENDER]: 'render',
  [StepName.PUBLISH]: 'publish',
  [StepName.NOTIFY]: 'notify',
};

function waitForAbort(step: StepName, signal: AbortSignal): Promise<never> {
  return new Promise((_, reject) => {
    const abort = () =>
      reject(new HangError(`simulated hang in ${step} was aborted`));
    if (signal.aborted) {
      abort();
      return;
    }
    signal.addEventListener('abort', abort, { once: true });
  });
}

export async function applySimulation(
  step: StepName,
  simulate: SimulateOptions | null,
  attemptsTotal: number,
  signal: AbortSignal,
): Promise<void> {
  if (!simulate) return;
  const mode = simulate[SIMULATE_KEY[step]];
  switch (mode) {
    case undefined:
      return;
    case 'transient':
      if (attemptsTotal <= simulate.transientFailures) {
        throw new TransientError(
          `simulated transient failure in ${step} (attempt ${attemptsTotal} of ${simulate.transientFailures})`,
        );
      }
      return;
    case 'permanent':
      throw new PermanentError(`simulated permanent failure in ${step}`);
    case 'hang':
      return waitForAbort(step, signal);
  }
}
