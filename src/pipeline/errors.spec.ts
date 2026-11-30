import { HangError, PermanentError, TransientError } from './errors.js';

describe('pipeline errors', () => {
  it.each([
    ['TransientError', new TransientError('t')],
    ['PermanentError', new PermanentError('p')],
    ['HangError', new HangError('h')],
  ])('%s is an Error with its own name', (name, err) => {
    expect(err).toBeInstanceOf(Error);
    expect(err.name).toBe(name);
  });

  it('keeps the message and cause', () => {
    const cause = new Error('root');
    const err = new TransientError('wrapped', { cause });

    expect(err.message).toBe('wrapped');
    expect(err.cause).toBe(cause);
  });
});
