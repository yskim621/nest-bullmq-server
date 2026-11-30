import { requestFingerprint } from './request-fingerprint.js';

describe('requestFingerprint', () => {
  it('returns 64 hex chars', () => {
    expect(requestFingerprint('POST', '/jobs', { a: 1 })).toMatch(
      /^[0-9a-f]{64}$/,
    );
  });

  it('ignores object key order, recursively', () => {
    const a = requestFingerprint('POST', '/jobs', {
      a: 1,
      b: { c: 2, d: [1, { e: 3, f: 4 }] },
    });
    const b = requestFingerprint('POST', '/jobs', {
      b: { d: [1, { f: 4, e: 3 }], c: 2 },
      a: 1,
    });

    expect(a).toBe(b);
  });

  it('keeps array order significant', () => {
    expect(requestFingerprint('POST', '/jobs', { a: [1, 2] })).not.toBe(
      requestFingerprint('POST', '/jobs', { a: [2, 1] }),
    );
  });

  it('differs when a body value differs', () => {
    expect(requestFingerprint('POST', '/jobs', { a: 1 })).not.toBe(
      requestFingerprint('POST', '/jobs', { a: 2 }),
    );
  });

  it('differs by method and path', () => {
    const base = requestFingerprint('POST', '/jobs', { a: 1 });

    expect(requestFingerprint('PUT', '/jobs', { a: 1 })).not.toBe(base);
    expect(requestFingerprint('POST', '/jobs/x', { a: 1 })).not.toBe(base);
  });

  it('is stable for the same input', () => {
    expect(requestFingerprint('POST', '/jobs', null)).toBe(
      requestFingerprint('POST', '/jobs', null),
    );
  });
});
