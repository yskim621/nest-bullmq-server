export interface BackoffOptions {
  baseMs: number;
  maxMs: number;
  random?: () => number;
}

export function computeBackoffMs(
  attempt: number,
  opts: BackoffOptions,
): number {
  const random = opts.random ?? Math.random;
  const cap = Math.min(opts.maxMs, opts.baseMs * 2 ** (attempt - 1));
  return random() * cap;
}
