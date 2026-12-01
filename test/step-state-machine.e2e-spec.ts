import { INestApplication } from '@nestjs/common';
import { StepName } from '../src/generated/prisma/enums.js';
import {
  CreateJobInput,
  NextStep,
  StepStateMachine,
} from '../src/pipeline/step-state-machine.js';
import { STEP_ORDER } from '../src/pipeline/step-order.js';
import { PrismaService } from '../src/prisma/prisma.service.js';
import { createTestApp, truncateAll } from './helpers/db.js';

const WORKER = 'worker-a';
const OTHER_WORKER = 'worker-b';

const input = (key: string): CreateJobInput => ({
  idempotencyKey: key,
  requestFingerprint: 'f'.repeat(64),
  tenantId: 'default',
  reviewRequired: false,
  sourceUrl: 'https://example.com/video.mp4',
  title: 'title',
  options: { quality: 'high' },
  callbackUrl: null,
  priority: 3,
  simulate: null,
});

describe('StepStateMachine (e2e)', () => {
  let app: INestApplication;
  let prisma: PrismaService;
  let sm: StepStateMachine;

  beforeAll(async () => {
    app = await createTestApp({}, [StepStateMachine]);
    prisma = app.get(PrismaService);
    sm = app.get(StepStateMachine);
  });

  beforeEach(async () => {
    await truncateAll(prisma);
  });

  afterAll(async () => {
    await truncateAll(prisma);
    await app.close();
  });

  const stepByName = (jobId: string, name: StepName) =>
    prisma.videoJobStep.findUniqueOrThrow({
      where: { jobId_name: { jobId, name } },
    });
  const stepById = (id: string) =>
    prisma.videoJobStep.findUniqueOrThrow({ where: { id } });
  const jobById = (id: string) =>
    prisma.videoJob.findUniqueOrThrow({ where: { id } });

  async function claimOrThrow(
    stepId: string,
    epoch: number,
    workerId = WORKER,
  ) {
    const result = await sm.claim(stepId, epoch, workerId);
    if (!result.claimed) throw new Error(`claim failed: ${result.reason}`);
    return result;
  }

  async function createAndClaimFirst(key: string) {
    const { job, firstStep } = await sm.createJob(input(key));
    const claimed = await claimOrThrow(firstStep.id, firstStep.epoch);
    return {
      job,
      step: claimed.step,
      owner: { workerId: WORKER, attempt: claimed.step.attempt },
    };
  }

  async function runUntil(jobId: string, target: StepName) {
    for (const name of STEP_ORDER) {
      const step = await stepByName(jobId, name);
      const claimed = await claimOrThrow(step.id, step.epoch);
      const owner = { workerId: WORKER, attempt: claimed.step.attempt };
      if (name === target) return { step: claimed.step, owner };
      const result = await sm.complete(step.id, owner, { done: name });
      if (!result) throw new Error(`complete failed for ${name}`);
    }
    throw new Error(`unreachable target ${target}`);
  }

  async function expireLease(stepId: string) {
    await prisma.$executeRaw`UPDATE video_job_steps SET claimed_until = DATE_SUB(NOW(3), INTERVAL 1 SECOND) WHERE id = ${stepId}`;
  }

  const expectNextStep = (
    next: NextStep | 'dead_letter' | null,
    name: StepName,
    epoch: number,
  ) => {
    expect(next).toMatchObject({ name, epoch, priority: 3 });
  };

  describe('createJob', () => {
    it('creates the job with six steps, ANALYZE QUEUED and the rest PENDING', async () => {
      const before = Date.now();
      const { job, firstStep } = await sm.createJob(input('create-1'));

      const steps = await prisma.videoJobStep.findMany({
        where: { jobId: job.id },
        orderBy: { seq: 'asc' },
      });
      expect(steps.map((s) => s.name)).toEqual(STEP_ORDER);
      expect(steps.map((s) => s.status)).toEqual([
        'QUEUED',
        'PENDING',
        'PENDING',
        'PENDING',
        'PENDING',
        'PENDING',
      ]);
      expect(
        steps.every(
          (s) => s.maxAttempts === 4 && s.epoch === 1 && s.attempt === 0,
        ),
      ).toBe(true);
      expect(firstStep.name).toBe('ANALYZE');
      expect(firstStep.status).toBe('QUEUED');
      expect(firstStep.availableAt).not.toBeNull();
      expect(
        Math.abs((firstStep.availableAt?.getTime() ?? 0) - before),
      ).toBeLessThan(5_000);

      const stored = await jobById(job.id);
      expect(stored.status).toBe('QUEUED');
      expect(stored.currentStep).toBe('ANALYZE');
      expect(stored.options).toEqual({ quality: 'high' });
      expect(stored.priority).toBe(3);
    });
  });

  describe('claim', () => {
    it('claims a QUEUED step once; the second claim is not_claimable', async () => {
      const { job, firstStep } = await sm.createJob(input('claim-1'));

      const first = await sm.claim(firstStep.id, 1, WORKER);
      expect(first.claimed).toBe(true);
      if (!first.claimed) return;
      expect(first.step.status).toBe('RUNNING');
      expect(first.step.attempt).toBe(1);
      expect(first.step.claimedBy).toBe(WORKER);
      expect(first.step.claimedUntil?.getTime()).toBeGreaterThan(
        first.step.startedAt?.getTime() ?? Infinity,
      );
      expect(first.attemptsTotal).toBe(1);
      expect((await jobById(job.id)).status).toBe('RUNNING');

      await expect(sm.claim(firstStep.id, 1, OTHER_WORKER)).resolves.toEqual({
        claimed: false,
        reason: 'not_claimable',
      });
    });

    it('rejects a mismatched epoch and an unknown step', async () => {
      const { firstStep } = await sm.createJob(input('claim-2'));

      await expect(sm.claim(firstStep.id, 2, WORKER)).resolves.toEqual({
        claimed: false,
        reason: 'epoch',
      });
      await expect(sm.claim('missing', 1, WORKER)).resolves.toEqual({
        claimed: false,
        reason: 'not_claimable',
      });
    });

    it('takes over a RUNNING step whose lease expired', async () => {
      const { step } = await createAndClaimFirst('claim-3');
      await expireLease(step.id);

      const taken = await sm.claim(step.id, 1, OTHER_WORKER);
      expect(taken.claimed).toBe(true);
      if (!taken.claimed) return;
      expect(taken.step.attempt).toBe(2);
      expect(taken.step.claimedBy).toBe(OTHER_WORKER);
      expect(taken.attemptsTotal).toBe(2);
    });
  });

  describe('heartbeat', () => {
    it('extends the lease for the owner only', async () => {
      const { step, owner } = await createAndClaimFirst('hb-1');

      await expect(
        sm.heartbeat(step.id, OTHER_WORKER, owner.attempt),
      ).resolves.toBe(false);
      await expect(
        sm.heartbeat(step.id, WORKER, owner.attempt + 1),
      ).resolves.toBe(false);
      await expect(sm.heartbeat(step.id, WORKER, owner.attempt)).resolves.toBe(
        true,
      );
      const after = await stepById(step.id);
      expect(after.claimedUntil?.getTime()).toBeGreaterThanOrEqual(
        step.claimedUntil?.getTime() ?? Infinity,
      );
    });
  });

  describe('complete', () => {
    it('returns null for a non-owner and advances to PLAN for the owner', async () => {
      const { job, step, owner } = await createAndClaimFirst('complete-1');

      await expect(
        sm.complete(
          step.id,
          { workerId: OTHER_WORKER, attempt: owner.attempt },
          {},
        ),
      ).resolves.toBeNull();
      await expect(
        sm.complete(
          step.id,
          { workerId: WORKER, attempt: owner.attempt + 1 },
          {},
        ),
      ).resolves.toBeNull();

      const result = await sm.complete(step.id, owner, { frames: 10 }, 5);
      expect(result?.jobCompleted).toBe(false);
      expectNextStep(result?.next ?? null, 'PLAN', 1);

      const analyze = await stepById(step.id);
      expect(analyze.status).toBe('COMPLETED');
      expect(analyze.output).toEqual({ frames: 10 });
      expect(analyze.finishedAt).not.toBeNull();
      const plan = await stepByName(job.id, 'PLAN');
      expect(plan.status).toBe('QUEUED');
      expect(plan.id).toBe(result?.next?.id);
      expect(plan.availableAt).not.toBeNull();
      const stored = await jobById(job.id);
      expect(stored.status).toBe('QUEUED');
      expect(stored.currentStep).toBe('PLAN');

      const attempts = await prisma.stepAttempt.findMany({
        where: { stepId: step.id },
      });
      expect(attempts).toHaveLength(1);
      expect(attempts[0].outcome).toBe('COMPLETED');
      expect(attempts[0].finishedAt).not.toBeNull();
      expect(attempts[0].costCents).toBe(5);

      await expect(sm.complete(step.id, owner, {})).resolves.toBeNull();
    });

    it('clears failure_class and last_error when a step completes after a TRANSIENT retry', async () => {
      const { step } = await createAndClaimFirst('complete-3');
      const failed = await sm.fail(
        step.id,
        { workerId: WORKER, attempt: 1 },
        { failureClass: 'TRANSIENT', error: 'boom 1' },
      );
      expect(failed?.decision).toBe('retry');
      const retried = await claimOrThrow(step.id, 1);
      expect(retried.step.failureClass).toBe('TRANSIENT');

      const result = await sm.complete(
        step.id,
        { workerId: WORKER, attempt: retried.step.attempt },
        { ok: true },
      );
      expect(result?.next?.name).toBe('PLAN');

      const after = await stepById(step.id);
      expect(after.status).toBe('COMPLETED');
      expect(after.failureClass).toBeNull();
      expect(after.lastError).toBeNull();
      const attempts = await prisma.stepAttempt.findMany({
        where: { stepId: step.id },
        orderBy: { attempt: 'asc' },
      });
      expect(attempts.map((a) => a.outcome)).toEqual([
        'TRANSIENT',
        'COMPLETED',
      ]);
    });

    it('completes the job when the last step finishes', async () => {
      const { job } = await sm.createJob(input('complete-2'));
      const { step, owner } = await runUntil(job.id, 'NOTIFY');

      const result = await sm.complete(step.id, owner, { sent: true });
      expect(result).toEqual({ next: null, jobCompleted: true });

      const stored = await jobById(job.id);
      expect(stored.status).toBe('COMPLETED');
      expect(stored.currentStep).toBeNull();
      expect(stored.completedAt).not.toBeNull();
      const steps = await prisma.videoJobStep.findMany({
        where: { jobId: job.id },
      });
      expect(steps.every((s) => s.status === 'COMPLETED')).toBe(true);
    });
  });

  describe('fail', () => {
    it('retries TRANSIENT failures three times, then dead-letters on the fourth', async () => {
      const { job, step } = await createAndClaimFirst('fail-1');

      for (let attempt = 1; attempt <= 3; attempt++) {
        const result = await sm.fail(
          step.id,
          { workerId: WORKER, attempt },
          { failureClass: 'TRANSIENT', error: `boom ${attempt}` },
        );
        expect(result?.decision).toBe('retry');
        if (result?.decision !== 'retry') return;

        const after = await stepById(step.id);
        expect(after.status).toBe('QUEUED');
        expect(after.attempt).toBe(attempt);
        expect(after.claimedBy).toBeNull();
        expect(after.claimedUntil).toBeNull();
        expect(after.failureClass).toBe('TRANSIENT');
        expect(after.lastError).toBe(`boom ${attempt}`);
        expect(after.availableAt?.getTime()).toBe(result.availableAt.getTime());
        expect(after.availableAt?.getTime()).toBeGreaterThanOrEqual(
          after.updatedAt.getTime(),
        );
        expect((await jobById(job.id)).status).toBe('QUEUED');

        await claimOrThrow(step.id, 1);
      }

      const dead = await sm.fail(
        step.id,
        { workerId: WORKER, attempt: 4 },
        { failureClass: 'TRANSIENT', error: 'boom 4' },
      );
      expect(dead).toEqual({ decision: 'dead_letter' });
      const after = await stepById(step.id);
      expect(after.status).toBe('DEAD_LETTER');
      expect(after.failureClass).toBe('TRANSIENT');
      expect(after.lastError).toBe('boom 4');
      expect(after.finishedAt).not.toBeNull();
      const stored = await jobById(job.id);
      expect(stored.status).toBe('DEAD_LETTER');
      expect(stored.currentStep).toBe('ANALYZE');

      const attempts = await prisma.stepAttempt.findMany({
        where: { stepId: step.id },
        orderBy: { attempt: 'asc' },
      });
      expect(attempts.map((a) => a.outcome)).toEqual([
        'TRANSIENT',
        'TRANSIENT',
        'TRANSIENT',
        'TRANSIENT',
      ]);
      expect(attempts.map((a) => a.error)).toEqual([
        'boom 1',
        'boom 2',
        'boom 3',
        'boom 4',
      ]);
    });

    it('dead-letters a PERMANENT failure on the first attempt', async () => {
      const { job, step, owner } = await createAndClaimFirst('fail-2');

      await expect(
        sm.fail(step.id, owner, {
          failureClass: 'PERMANENT',
          error: 'bad input',
        }),
      ).resolves.toEqual({
        decision: 'dead_letter',
      });
      expect((await stepById(step.id)).status).toBe('DEAD_LETTER');
      expect((await jobById(job.id)).status).toBe('DEAD_LETTER');
    });

    it('retries HANG twice and dead-letters on the third HANG', async () => {
      const { step } = await createAndClaimFirst('fail-3');

      for (let attempt = 1; attempt <= 2; attempt++) {
        const result = await sm.fail(
          step.id,
          { workerId: WORKER, attempt },
          { failureClass: 'HANG', error: 'timeout' },
        );
        expect(result?.decision).toBe('retry');
        await claimOrThrow(step.id, 1);
      }

      await expect(
        sm.fail(
          step.id,
          { workerId: WORKER, attempt: 3 },
          { failureClass: 'HANG', error: 'timeout' },
        ),
      ).resolves.toEqual({
        decision: 'dead_letter',
      });
      const after = await stepById(step.id);
      expect(after.status).toBe('DEAD_LETTER');
      expect(after.failureClass).toBe('HANG');
    });

    it('returns null for a non-owner', async () => {
      const { step, owner } = await createAndClaimFirst('fail-4');

      await expect(
        sm.fail(
          step.id,
          { workerId: OTHER_WORKER, attempt: owner.attempt },
          { failureClass: 'TRANSIENT', error: 'x' },
        ),
      ).resolves.toBeNull();
      expect((await stepById(step.id)).status).toBe('RUNNING');
    });
  });

  describe('retryDeadLetter / discardDeadLetter', () => {
    it('requeues a dead-lettered step with a new epoch and resets the job to QUEUED', async () => {
      const { job, step, owner } = await createAndClaimFirst('dlq-1');
      await sm.fail(step.id, owner, {
        failureClass: 'PERMANENT',
        error: 'bad',
      });

      const next = await sm.retryDeadLetter(step.id);
      expectNextStep(next, 'ANALYZE', 2);

      const after = await stepById(step.id);
      expect(after).toMatchObject({
        status: 'QUEUED',
        epoch: 2,
        attempt: 0,
        failureClass: null,
        lastError: null,
        claimedBy: null,
        claimedUntil: null,
        finishedAt: null,
      });
      expect(after.availableAt).not.toBeNull();
      expect((await jobById(job.id)).status).toBe('QUEUED');

      await expect(sm.retryDeadLetter(step.id)).resolves.toBeNull();
    });

    it('counts attempts across epochs after a dead-letter retry', async () => {
      const { step, owner } = await createAndClaimFirst('dlq-2');
      await sm.fail(step.id, owner, {
        failureClass: 'PERMANENT',
        error: 'bad',
      });
      await sm.retryDeadLetter(step.id);

      const claimed = await claimOrThrow(step.id, 2);
      expect(claimed.step.attempt).toBe(1);
      expect(claimed.step.epoch).toBe(2);
      expect(claimed.attemptsTotal).toBe(2);
    });

    it('discards a dead-lettered step by cancelling the job and its remaining steps', async () => {
      const { job, step, owner } = await createAndClaimFirst('dlq-3');
      await sm.fail(step.id, owner, {
        failureClass: 'PERMANENT',
        error: 'bad',
      });

      await expect(sm.discardDeadLetter(step.id)).resolves.toBe(true);
      const steps = await prisma.videoJobStep.findMany({
        where: { jobId: job.id },
        orderBy: { seq: 'asc' },
      });
      expect(steps.map((s) => s.status)).toEqual([
        'DEAD_LETTER',
        'CANCELLED',
        'CANCELLED',
        'CANCELLED',
        'CANCELLED',
        'CANCELLED',
      ]);
      expect((await jobById(job.id)).status).toBe('CANCELLED');
      await expect(sm.isJobCancelled(job.id)).resolves.toBe(true);

      await expect(sm.discardDeadLetter(step.id)).resolves.toBe(true);
      expect((await jobById(job.id)).status).toBe('CANCELLED');
      await expect(sm.discardDeadLetter('missing')).resolves.toBe(false);
    });
  });

  describe('cancelJob', () => {
    it('cancels every non-terminal step so the running owner can no longer complete', async () => {
      const { job, step, owner } = await createAndClaimFirst('cancel-1');
      await expect(sm.isJobCancelled(job.id)).resolves.toBe(false);

      const result = await sm.cancelJob(job.id);
      expect(result).toEqual({ cancelled: true, removable: [] });

      await expect(sm.complete(step.id, owner, {})).resolves.toBeNull();
      const steps = await prisma.videoJobStep.findMany({
        where: { jobId: job.id },
      });
      expect(steps.every((s) => s.status === 'CANCELLED')).toBe(true);
      expect((await jobById(job.id)).status).toBe('CANCELLED');
      await expect(sm.isJobCancelled(job.id)).resolves.toBe(true);

      await expect(sm.cancelJob(job.id)).resolves.toEqual({
        cancelled: false,
        removable: [],
      });
    });

    it('reports QUEUED steps as removable and keeps completed steps intact', async () => {
      const { job, step, owner } = await createAndClaimFirst('cancel-2');
      const completed = await sm.complete(step.id, owner, {});

      const result = await sm.cancelJob(job.id);
      expect(result.cancelled).toBe(true);
      expect(result.removable).toEqual([
        { id: completed?.next?.id, jobId: job.id, name: 'PLAN', epoch: 1 },
      ]);
      expect((await stepById(step.id)).status).toBe('COMPLETED');
    });

    it('does not cancel a completed or unknown job', async () => {
      const { job } = await sm.createJob(input('cancel-3'));
      const { step, owner } = await runUntil(job.id, 'NOTIFY');
      await sm.complete(step.id, owner, {});

      await expect(sm.cancelJob(job.id)).resolves.toEqual({
        cancelled: false,
        removable: [],
      });
      await expect(sm.cancelJob('missing')).resolves.toEqual({
        cancelled: false,
        removable: [],
      });
    });
  });

  describe('requeueStale', () => {
    it('returns null while the lease is still valid', async () => {
      const { step } = await createAndClaimFirst('stale-1');
      await expect(sm.requeueStale(step.id)).resolves.toBeNull();
      expect((await stepById(step.id)).status).toBe('RUNNING');
    });

    it('requeues an expired RUNNING step with epoch+1 and records a HANG attempt', async () => {
      const { job, step } = await createAndClaimFirst('stale-2');
      await expireLease(step.id);

      const next = await sm.requeueStale(step.id);
      expectNextStep(next, 'ANALYZE', 2);

      const after = await stepById(step.id);
      expect(after).toMatchObject({
        status: 'QUEUED',
        epoch: 2,
        attempt: 1,
        claimedBy: null,
        claimedUntil: null,
      });
      expect(after.availableAt).not.toBeNull();
      const attempts = await prisma.stepAttempt.findMany({
        where: { stepId: step.id },
      });
      expect(attempts).toHaveLength(1);
      expect(attempts[0].outcome).toBe('HANG');
      expect(attempts[0].finishedAt).not.toBeNull();
      expect((await jobById(job.id)).status).toBe('QUEUED');

      const claimed = await claimOrThrow(step.id, 2);
      expect(claimed.step.attempt).toBe(2);
      expect(claimed.attemptsTotal).toBe(2);
    });

    it('dead-letters an expired step that has no attempts left', async () => {
      const { job, step } = await createAndClaimFirst('stale-3');
      await prisma.videoJobStep.update({
        where: { id: step.id },
        data: { maxAttempts: 1 },
      });
      await expireLease(step.id);

      await expect(sm.requeueStale(step.id)).resolves.toBe('dead_letter');
      const after = await stepById(step.id);
      expect(after).toMatchObject({
        status: 'DEAD_LETTER',
        failureClass: 'HANG',
        lastError: 'stale lease',
      });
      expect((await jobById(job.id)).status).toBe('DEAD_LETTER');
    });
  });

  describe('callbacks', () => {
    it('markWaitingCallback then applyCallback(succeeded) advances to PUBLISH', async () => {
      const { job } = await sm.createJob(input('cb-1'));
      const { step, owner } = await runUntil(job.id, 'RENDER');

      await expect(
        sm.markWaitingCallback(
          step.id,
          { workerId: OTHER_WORKER, attempt: owner.attempt },
          'req-x',
        ),
      ).resolves.toBe(false);
      await expect(
        sm.markWaitingCallback(step.id, owner, 'req-1'),
      ).resolves.toBe(true);
      const waiting = await stepById(step.id);
      expect(waiting.status).toBe('WAITING_CALLBACK');
      expect(waiting.externalRequestId).toBe('req-1');
      expect((await jobById(job.id)).status).toBe('RUNNING');
      await expect(
        sm.markWaitingCallback(step.id, owner, 'req-1'),
      ).resolves.toBe(false);

      const applied = await sm.applyCallback('req-1', {
        status: 'succeeded',
        outputUrl: 'https://cdn/out.mp4',
      });
      expect(applied.result).toBe('applied');
      if (applied.result !== 'applied') return;
      expect(applied.jobCompleted).toBe(false);
      expectNextStep(applied.next, 'PUBLISH', 1);

      const render = await stepById(step.id);
      expect(render.status).toBe('COMPLETED');
      expect(render.output).toEqual({ outputUrl: 'https://cdn/out.mp4' });
      expect((await stepByName(job.id, 'PUBLISH')).status).toBe('QUEUED');
      const attempts = await prisma.stepAttempt.findMany({
        where: { stepId: step.id },
      });
      expect(attempts.map((a) => [a.outcome, a.costCents])).toEqual([
        ['COMPLETED', 20],
      ]);

      await expect(
        sm.applyCallback('req-1', { status: 'succeeded' }),
      ).resolves.toEqual({ result: 'not_waiting' });
      await expect(
        sm.applyCallback('unknown', { status: 'succeeded' }),
      ).resolves.toEqual({ result: 'not_found' });
    });

    it('applyCallback(failed) dead-letters the step as PERMANENT', async () => {
      const { job } = await sm.createJob(input('cb-2'));
      const { step, owner } = await runUntil(job.id, 'RENDER');
      await sm.markWaitingCallback(step.id, owner, 'req-2');

      await expect(
        sm.applyCallback('req-2', {
          status: 'failed',
          error: 'render crashed',
        }),
      ).resolves.toEqual({
        result: 'applied',
        next: null,
        jobCompleted: false,
      });
      const after = await stepById(step.id);
      expect(after).toMatchObject({
        status: 'DEAD_LETTER',
        failureClass: 'PERMANENT',
        lastError: 'render crashed',
      });
      expect((await jobById(job.id)).status).toBe('DEAD_LETTER');
    });

    it('requeueWaitingCallback requeues with epoch+1 or dead-letters when attempts are exhausted', async () => {
      const { job } = await sm.createJob(input('cb-3'));
      const { step, owner } = await runUntil(job.id, 'RENDER');
      await expect(sm.requeueWaitingCallback(step.id)).resolves.toBeNull();
      await sm.markWaitingCallback(step.id, owner, 'req-3');

      const next = await sm.requeueWaitingCallback(step.id);
      expectNextStep(next, 'RENDER', 2);
      const after = await stepById(step.id);
      expect(after).toMatchObject({
        status: 'QUEUED',
        epoch: 2,
        attempt: 1,
        failureClass: 'TRANSIENT',
        lastError: 'callback timeout',
      });
      expect((await jobById(job.id)).status).toBe('QUEUED');
      const attempts = await prisma.stepAttempt.findMany({
        where: { stepId: step.id },
      });
      expect(attempts.map((a) => a.outcome)).toEqual(['TRANSIENT']);

      const again = await claimOrThrow(step.id, 2);
      await prisma.videoJobStep.update({
        where: { id: step.id },
        data: { maxAttempts: 2 },
      });
      await sm.markWaitingCallback(
        step.id,
        { workerId: WORKER, attempt: again.step.attempt },
        'req-4',
      );
      await expect(sm.requeueWaitingCallback(step.id)).resolves.toBe(
        'dead_letter',
      );
      expect((await stepById(step.id)).status).toBe('DEAD_LETTER');
    });
  });

  describe('releaseClaim / countActiveForTenant', () => {
    it('releaseClaim rewinds a claimed step to QUEUED with attempt-1, deletes the attempt row and resyncs the job', async () => {
      const { job, step, owner } = await createAndClaimFirst('release-1');
      expect(step.attempt).toBe(1);
      expect((await jobById(job.id)).status).toBe('RUNNING');

      await expect(sm.releaseClaim(step.id, owner)).resolves.toBe(true);

      const after = await stepById(step.id);
      expect(after).toMatchObject({
        status: 'QUEUED',
        attempt: 0,
        epoch: 1,
        claimedBy: null,
        claimedUntil: null,
      });
      expect(after.availableAt).not.toBeNull();
      await expect(
        prisma.stepAttempt.count({ where: { stepId: step.id } }),
      ).resolves.toBe(0);
      expect((await jobById(job.id)).status).toBe('QUEUED');

      await expect(sm.releaseClaim(step.id, owner)).resolves.toBe(false);

      const again = await claimOrThrow(step.id, 1);
      expect(again.step.attempt).toBe(1);
      expect(again.attemptsTotal).toBe(1);
    });

    it('releaseClaim returns false and changes nothing for a non-owner', async () => {
      const { step } = await createAndClaimFirst('release-2');

      await expect(
        sm.releaseClaim(step.id, { workerId: OTHER_WORKER, attempt: 1 }),
      ).resolves.toBe(false);
      await expect(
        sm.releaseClaim(step.id, { workerId: WORKER, attempt: 2 }),
      ).resolves.toBe(false);

      const after = await stepById(step.id);
      expect(after).toMatchObject({
        status: 'RUNNING',
        attempt: 1,
        claimedBy: WORKER,
      });
      await expect(
        prisma.stepAttempt.count({ where: { stepId: step.id } }),
      ).resolves.toBe(1);
    });

    it('countActiveForTenant counts RUNNING steps of other jobs in the same tenant only', async () => {
      const a1 = await sm.createJob({ ...input('tenant-a1'), tenantId: 'a' });
      const a2 = await sm.createJob({ ...input('tenant-a2'), tenantId: 'a' });
      const a3 = await sm.createJob({ ...input('tenant-a3'), tenantId: 'a' });
      const b1 = await sm.createJob({ ...input('tenant-b1'), tenantId: 'b' });
      await claimOrThrow(a1.firstStep.id, 1);
      const claimedA2 = await claimOrThrow(a2.firstStep.id, 1);
      await claimOrThrow(b1.firstStep.id, 1);

      await expect(sm.countActiveForTenant('a', a1.job.id)).resolves.toBe(1);
      await expect(sm.countActiveForTenant('a', a3.job.id)).resolves.toBe(2);
      await expect(sm.countActiveForTenant('b', b1.job.id)).resolves.toBe(0);
      await expect(sm.countActiveForTenant('c', a1.job.id)).resolves.toBe(0);

      await sm.releaseClaim(a2.firstStep.id, {
        workerId: WORKER,
        attempt: claimedA2.step.attempt,
      });
      await expect(sm.countActiveForTenant('a', a1.job.id)).resolves.toBe(0);
    });
  });
});
