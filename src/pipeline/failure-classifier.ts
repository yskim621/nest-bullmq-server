import { ZodError } from 'zod';
import { FailureClass } from '../generated/prisma/enums.js';
import { HangError, PermanentError, TransientError } from './errors.js';

const PERMANENT_PRISMA_CODES: ReadonlySet<string> = new Set(['P2002', 'P2003']);
const PERMANENT_HTTP_STATUSES: ReadonlySet<number> = new Set([400, 404]);

function prop(err: object, key: string): unknown {
  return key in err ? Reflect.get(err, key) : undefined;
}

function httpStatusOf(err: object): number | undefined {
  const status = prop(err, 'status');
  if (typeof status === 'number') return status;
  const statusCode = prop(err, 'statusCode');
  return typeof statusCode === 'number' ? statusCode : undefined;
}

export function isRateLimited(err: unknown): boolean {
  return typeof err === 'object' && err !== null && httpStatusOf(err) === 429;
}

export function classifyFailure(err: unknown): FailureClass {
  if (typeof err !== 'object' || err === null) return FailureClass.TRANSIENT;

  if (err instanceof PermanentError || err instanceof ZodError)
    return FailureClass.PERMANENT;
  if (err instanceof HangError) return FailureClass.HANG;
  if (err instanceof TransientError) return FailureClass.TRANSIENT;

  if (prop(err, 'name') === 'AbortError') return FailureClass.HANG;

  const code = prop(err, 'code');
  if (typeof code === 'string' && PERMANENT_PRISMA_CODES.has(code))
    return FailureClass.PERMANENT;

  const status = httpStatusOf(err);
  if (status !== undefined && PERMANENT_HTTP_STATUSES.has(status))
    return FailureClass.PERMANENT;

  return FailureClass.TRANSIENT;
}
