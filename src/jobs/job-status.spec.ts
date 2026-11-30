import { deriveJobStatus } from './job-status.js';

const steps = (
  ...statuses: Parameters<typeof deriveJobStatus>[0][number]['status'][]
) => statuses.map((status) => ({ status }));

describe('deriveJobStatus', () => {
  it('DEAD_LETTER when any step is dead-lettered', () => {
    expect(
      deriveJobStatus(steps('COMPLETED', 'DEAD_LETTER', 'PENDING'), false),
    ).toBe('DEAD_LETTER');
  });

  it('CANCELLED when the job is cancelled', () => {
    expect(
      deriveJobStatus(steps('COMPLETED', 'CANCELLED', 'PENDING'), true),
    ).toBe('CANCELLED');
  });

  it('COMPLETED when every step is completed', () => {
    expect(deriveJobStatus(steps('COMPLETED', 'COMPLETED'), false)).toBe(
      'COMPLETED',
    );
  });

  it.each(['RUNNING', 'WAITING_CALLBACK'] as const)(
    'RUNNING when a step is %s',
    (status) => {
      expect(
        deriveJobStatus(steps('COMPLETED', status, 'PENDING'), false),
      ).toBe('RUNNING');
    },
  );

  it('QUEUED otherwise', () => {
    expect(deriveJobStatus(steps('QUEUED', 'PENDING'), false)).toBe('QUEUED');
    expect(deriveJobStatus([], false)).toBe('QUEUED');
  });

  it('prefers DEAD_LETTER over CANCELLED and RUNNING', () => {
    expect(deriveJobStatus(steps('RUNNING', 'DEAD_LETTER'), true)).toBe(
      'DEAD_LETTER',
    );
  });

  it('prefers CANCELLED over COMPLETED', () => {
    expect(deriveJobStatus(steps('COMPLETED'), true)).toBe('CANCELLED');
  });
});
