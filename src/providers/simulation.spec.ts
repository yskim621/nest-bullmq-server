import { StepName } from '../generated/prisma/enums.js';
import { simulateSchema } from '../jobs/jobs.schemas.js';
import {
  HangError,
  PermanentError,
  TransientError,
} from '../pipeline/errors.js';
import { applySimulation } from './simulation.js';

const simulate = (input: object) => simulateSchema.parse(input);
const signal = () => new AbortController().signal;
const tick = () => new Promise((resolve) => setTimeout(resolve, 20));

describe('applySimulation', () => {
  it('does nothing without simulate options or when the step has no mode', async () => {
    await expect(
      applySimulation(StepName.ANALYZE, null, 1, signal()),
    ).resolves.toBeUndefined();
    await expect(
      applySimulation(
        StepName.PLAN,
        simulate({ analyze: 'permanent' }),
        1,
        signal(),
      ),
    ).resolves.toBeUndefined();
  });

  it('transient: throws TransientError while attemptsTotal <= transientFailures, then passes', async () => {
    const options = simulate({ analyze: 'transient' });

    await expect(
      applySimulation(StepName.ANALYZE, options, 1, signal()),
    ).rejects.toBeInstanceOf(TransientError);
    await expect(
      applySimulation(StepName.ANALYZE, options, 2, signal()),
    ).resolves.toBeUndefined();
  });

  it('transient: honours transientFailures counted over attemptsTotal', async () => {
    const options = simulate({ render: 'transient', transientFailures: 3 });

    await expect(
      applySimulation(StepName.RENDER, options, 3, signal()),
    ).rejects.toBeInstanceOf(TransientError);
    await expect(
      applySimulation(StepName.RENDER, options, 4, signal()),
    ).resolves.toBeUndefined();
  });

  it('review: honours the review key', async () => {
    await expect(
      applySimulation(StepName.REVIEW, simulate({ review: 'permanent' }), 1, signal()),
    ).rejects.toBeInstanceOf(PermanentError);
    await expect(
      applySimulation(StepName.REVIEW, simulate({ plan: 'permanent' }), 1, signal()),
    ).resolves.toBeUndefined();
  });

  it('permanent: always throws PermanentError', async () => {
    const options = simulate({ publish: 'permanent' });

    await expect(
      applySimulation(StepName.PUBLISH, options, 1, signal()),
    ).rejects.toBeInstanceOf(PermanentError);
    await expect(
      applySimulation(StepName.PUBLISH, options, 9, signal()),
    ).rejects.toBeInstanceOf(PermanentError);
  });

  it('hang: stays pending until the signal aborts, then throws HangError', async () => {
    const controller = new AbortController();
    let settled = false;
    const pending = applySimulation(
      StepName.NOTIFY,
      simulate({ notify: 'hang' }),
      1,
      controller.signal,
    ).finally(() => {
      settled = true;
    });
    const guarded = pending.catch(() => undefined);

    await tick();
    expect(settled).toBe(false);

    controller.abort();
    await expect(pending).rejects.toBeInstanceOf(HangError);
    await guarded;
  });

  it('hang: throws HangError immediately when the signal is already aborted', async () => {
    const controller = new AbortController();
    controller.abort();

    await expect(
      applySimulation(
        StepName.ANALYZE,
        simulate({ analyze: 'hang' }),
        1,
        controller.signal,
      ),
    ).rejects.toBeInstanceOf(HangError);
  });

  it('rate_limited: throws a 429-status error rateLimitedTimes times per counter key, then passes', async () => {
    const options = simulate({ render: 'rate_limited', rateLimitedTimes: 2 });

    await expect(
      applySimulation(StepName.RENDER, options, 1, signal(), 'job-rl-1'),
    ).rejects.toMatchObject({ status: 429 });
    await expect(
      applySimulation(StepName.RENDER, options, 1, signal(), 'job-rl-1'),
    ).rejects.toMatchObject({ status: 429 });
    await expect(
      applySimulation(StepName.RENDER, options, 1, signal(), 'job-rl-1'),
    ).resolves.toBeUndefined();
    await expect(
      applySimulation(StepName.RENDER, options, 1, signal(), 'job-rl-2'),
    ).rejects.toMatchObject({ status: 429 });
    await expect(
      applySimulation(StepName.PLAN, options, 1, signal(), 'job-rl-1'),
    ).resolves.toBeUndefined();
  });

  it('slowMs: waits before applying the mode and rejects with AbortError when the signal aborts first', async () => {
    const started = Date.now();
    await expect(
      applySimulation(StepName.PLAN, simulate({ slowMs: 60 }), 1, signal()),
    ).resolves.toBeUndefined();
    expect(Date.now() - started).toBeGreaterThanOrEqual(50);

    const controller = new AbortController();
    const pending = applySimulation(
      StepName.PLAN,
      simulate({ plan: 'permanent', slowMs: 5_000 }),
      1,
      controller.signal,
    );
    const guarded = pending.catch(() => undefined);
    await tick();
    controller.abort();
    await expect(pending).rejects.toMatchObject({ name: 'AbortError' });
    await guarded;
  });
});
