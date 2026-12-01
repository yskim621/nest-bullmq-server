import { StepStatus } from '../generated/prisma/enums.js';
import { NON_TERMINAL_STEP_STATUSES, isTransitionAllowed } from './transitions.js';

const ALL = Object.values(StepStatus);

describe('isTransitionAllowed', () => {
  const allowed: ReadonlyArray<readonly [StepStatus, StepStatus]> = [
    ['PENDING', 'QUEUED'],
    ['QUEUED', 'RUNNING'],
    ['RUNNING', 'COMPLETED'],
    ['RUNNING', 'WAITING_CALLBACK'],
    ['RUNNING', 'WAITING_REVIEW'],
    ['RUNNING', 'QUEUED'],
    ['RUNNING', 'DEAD_LETTER'],
    ['WAITING_CALLBACK', 'COMPLETED'],
    ['WAITING_CALLBACK', 'QUEUED'],
    ['WAITING_CALLBACK', 'DEAD_LETTER'],
    ['WAITING_REVIEW', 'COMPLETED'],
    ['DEAD_LETTER', 'QUEUED'],
    ['PENDING', 'CANCELLED'],
    ['QUEUED', 'CANCELLED'],
    ['RUNNING', 'CANCELLED'],
    ['WAITING_CALLBACK', 'CANCELLED'],
    ['WAITING_REVIEW', 'CANCELLED'],
  ];

  it.each(allowed)('%s -> %s is allowed', (from, to) => {
    expect(isTransitionAllowed(from, to)).toBe(true);
  });

  it.each([
    ['COMPLETED', 'QUEUED'],
    ['PENDING', 'RUNNING'],
    ['DEAD_LETTER', 'RUNNING'],
    ['COMPLETED', 'CANCELLED'],
    ['CANCELLED', 'QUEUED'],
    ['QUEUED', 'COMPLETED'],
    ['WAITING_REVIEW', 'RUNNING'],
    ['WAITING_REVIEW', 'QUEUED'],
    ['WAITING_REVIEW', 'DEAD_LETTER'],
  ] as const)('%s -> %s is rejected', (from, to) => {
    expect(isTransitionAllowed(from, to)).toBe(false);
  });

  it('rejects every pair outside the table', () => {
    const outside = ALL.flatMap((from) =>
      ALL.map((to) => [from, to] as const),
    ).filter(([from, to]) => !allowed.some(([f, t]) => f === from && t === to));
    expect(outside.length).toBe(ALL.length * ALL.length - allowed.length);
    for (const [from, to] of outside)
      expect(isTransitionAllowed(from, to)).toBe(false);
  });
});

describe('NON_TERMINAL_STEP_STATUSES', () => {
  it('includes WAITING_REVIEW', () => {
    expect(NON_TERMINAL_STEP_STATUSES).toContain('WAITING_REVIEW');
  });
});
