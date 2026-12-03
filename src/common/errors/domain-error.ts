import { HttpStatus } from '@nestjs/common';

export const ERROR_CODES = {
  VALIDATION_FAILED: HttpStatus.BAD_REQUEST,
  IDEMPOTENCY_KEY_REQUIRED: HttpStatus.BAD_REQUEST,
  IDEMPOTENCY_KEY_REUSED: HttpStatus.UNPROCESSABLE_ENTITY,
  JOB_NOT_FOUND: HttpStatus.NOT_FOUND,
  STEP_NOT_FOUND: HttpStatus.NOT_FOUND,
  JOB_ALREADY_TERMINAL: HttpStatus.CONFLICT,
  JOB_NOT_WAITING_REVIEW: HttpStatus.CONFLICT,
  STEP_NOT_DEAD_LETTER: HttpStatus.CONFLICT,
  NOT_FOUND: HttpStatus.NOT_FOUND,
  CONFLICT: HttpStatus.CONFLICT,
  HTTP_ERROR: HttpStatus.INTERNAL_SERVER_ERROR,
  INTERNAL_ERROR: HttpStatus.INTERNAL_SERVER_ERROR,
} as const;

export type ErrorCode = keyof typeof ERROR_CODES;

export type ErrorBody = {
  statusCode: number;
  code: ErrorCode;
  message: string;
  details?: unknown;
};

export class DomainError extends Error {
  readonly status: number;

  constructor(
    readonly code: ErrorCode,
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = 'DomainError';
    this.status = ERROR_CODES[code];
  }

  toBody(): ErrorBody {
    return { statusCode: this.status, code: this.code, message: this.message };
  }
}
