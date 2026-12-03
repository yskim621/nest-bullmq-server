export class TransientError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'TransientError';
  }
}

export class PermanentError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'PermanentError';
  }
}

export class HangError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'HangError';
  }
}

export class RateLimitedError extends Error {
  readonly status = 429;

  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'RateLimitedError';
  }
}
