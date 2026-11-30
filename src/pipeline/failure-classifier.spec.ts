import { z } from 'zod';
import { classifyFailure } from './failure-classifier.js';
import { HangError, PermanentError, TransientError } from './errors.js';

function errorWith(props: Record<string, unknown>): Error {
  return Object.assign(new Error('x'), props);
}

describe('classifyFailure', () => {
  it.each([
    ['PermanentError', new PermanentError('p')],
    ['ZodError', z.string().safeParse(1).error],
    ['Prisma P2002', errorWith({ code: 'P2002' })],
    ['Prisma P2003', errorWith({ code: 'P2003' })],
    ['HTTP 400', errorWith({ status: 400 })],
    ['HTTP 404 via statusCode', errorWith({ statusCode: 404 })],
  ])('%s -> PERMANENT', (_label, err) => {
    expect(classifyFailure(err)).toBe('PERMANENT');
  });

  it.each([
    ['HangError', new HangError('h')],
    ['AbortError', errorWith({ name: 'AbortError' })],
  ])('%s -> HANG', (_label, err) => {
    expect(classifyFailure(err)).toBe('HANG');
  });

  it.each([
    ['TransientError', new TransientError('t')],
    ['MySQL 1213 deadlock', errorWith({ errno: 1213 })],
    ['MySQL 1205 lock wait', errorWith({ errno: 1205 })],
    ['ECONNRESET', errorWith({ code: 'ECONNRESET' })],
    ['ETIMEDOUT', errorWith({ code: 'ETIMEDOUT' })],
    ['HTTP 429', errorWith({ status: 429 })],
    ['HTTP 503', errorWith({ status: 503 })],
    ['plain Error', new Error('x')],
    ['non-error value', 'boom'],
    ['null', null],
  ])('%s -> TRANSIENT', (_label, err) => {
    expect(classifyFailure(err)).toBe('TRANSIENT');
  });
});
