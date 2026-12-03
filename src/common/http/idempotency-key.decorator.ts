import { createParamDecorator, ExecutionContext } from '@nestjs/common';
import type { Request } from 'express';
import { z } from 'zod';
import { DomainError } from '../errors/domain-error.js';

export const idempotencyKeySchema = z.string().min(1).max(128);

export const IdempotencyKey = createParamDecorator(
  (_data: unknown, ctx: ExecutionContext): string => {
    const header = ctx
      .switchToHttp()
      .getRequest<Request>()
      .header('idempotency-key');
    const parsed = idempotencyKeySchema.safeParse(header);
    if (!parsed.success) {
      throw new DomainError(
        'IDEMPOTENCY_KEY_REQUIRED',
        'Idempotency-Key header is required (1-128 characters)',
      );
    }
    return parsed.data;
  },
);
