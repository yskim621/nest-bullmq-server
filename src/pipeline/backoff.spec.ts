import { computeBackoffMs } from './backoff.js';

const opts = { baseMs: 1000, maxMs: 60000 };

describe('computeBackoffMs', () => {
  it.each([
    [1, 1000],
    [2, 2000],
    [7, 60000],
  ])('attempt %i with random=1 returns %i', (attempt, expected) => {
    expect(computeBackoffMs(attempt, { ...opts, random: () => 1 })).toBe(
      expected,
    );
  });

  it('returns 0 when random=0', () => {
    expect(computeBackoffMs(3, { ...opts, random: () => 0 })).toBe(0);
  });

  it('stays within [0, cap] with the default random source', () => {
    for (let i = 0; i < 100; i += 1) {
      const ms = computeBackoffMs(7, opts);
      expect(ms).toBeGreaterThanOrEqual(0);
      expect(ms).toBeLessThanOrEqual(60000);
    }
  });

  it('scales random by the attempt cap', () => {
    expect(computeBackoffMs(3, { ...opts, random: () => 0.5 })).toBe(2000);
  });
});
