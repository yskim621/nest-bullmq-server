import { createHash } from 'node:crypto';

function canonicalize(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(canonicalize);
  if (typeof value === 'object' && value !== null) {
    const entries = Object.entries(value)
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
      .map(([key, val]) => [key, canonicalize(val)]);
    return Object.fromEntries(entries);
  }
  return value;
}

export function requestFingerprint(
  method: string,
  path: string,
  body: unknown,
): string {
  const canonical = JSON.stringify(canonicalize({ method, path, body }));
  return createHash('sha256').update(canonical).digest('hex');
}
