import { STEP_ORDER, nextStep, queueNameOf } from './step-order.js';

describe('STEP_ORDER', () => {
  it('lists the six steps in pipeline order', () => {
    expect(STEP_ORDER).toHaveLength(6);
    expect(STEP_ORDER).toEqual([
      'ANALYZE',
      'PLAN',
      'REVIEW',
      'RENDER',
      'PUBLISH',
      'NOTIFY',
    ]);
  });
});

describe('nextStep', () => {
  it.each([
    ['ANALYZE', 'PLAN'],
    ['PLAN', 'REVIEW'],
    ['REVIEW', 'RENDER'],
    ['RENDER', 'PUBLISH'],
    ['PUBLISH', 'NOTIFY'],
  ] as const)('%s -> %s', (name, expected) => {
    expect(nextStep(name)).toBe(expected);
  });

  it('returns null after NOTIFY', () => {
    expect(nextStep('NOTIFY')).toBeNull();
  });
});

describe('queueNameOf', () => {
  it.each([
    ['ANALYZE', 'video-analyze'],
    ['PLAN', 'video-plan'],
    ['REVIEW', 'video-review'],
    ['RENDER', 'video-render'],
    ['PUBLISH', 'video-publish'],
    ['NOTIFY', 'video-notify'],
  ] as const)('%s -> %s', (name, expected) => {
    expect(queueNameOf(name)).toBe(expected);
  });
});
