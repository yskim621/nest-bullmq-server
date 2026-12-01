import { z } from 'zod';
import { JobStatus } from '../generated/prisma/enums.js';

const simulatedFailure = z
  .enum(['transient', 'permanent', 'hang', 'rate_limited'])
  .optional();

export const simulateSchema = z.object({
  analyze: simulatedFailure,
  plan: simulatedFailure,
  review: simulatedFailure,
  render: simulatedFailure,
  publish: simulatedFailure,
  notify: simulatedFailure,
  transientFailures: z.number().int().min(1).default(1),
  rateLimitedTimes: z.number().int().min(1).default(1),
  slowMs: z.number().int().min(0).optional(),
  renderCallback: z.enum(['auto', 'never']).default('auto'),
  renderStatus: z.enum(['succeeded', 'failed', 'unknown']).default('unknown'),
});

export type SimulateOptions = z.infer<typeof simulateSchema>;

export const createJobSchema = z.object({
  sourceUrl: z.url(),
  title: z.string().min(1).max(256),
  tenantId: z.string().min(1).max(64).default('default'),
  reviewRequired: z.boolean().default(false),
  options: z.record(z.string(), z.json()).optional(),
  callbackUrl: z.url().optional(),
  priority: z.number().int().min(0).max(10).default(0),
  simulate: simulateSchema.optional(),
});

export type CreateJobDto = z.infer<typeof createJobSchema>;

export const idempotencyKeySchema = z.string().min(1).max(128);

export const listJobsQuerySchema = z.object({
  status: z.enum(JobStatus).optional(),
  limit: z.coerce.number().int().min(1).max(200).default(50),
});

export type ListJobsQuery = z.infer<typeof listJobsQuerySchema>;

export const reviewDecisionSchema = z.object({
  decision: z.enum(['approve', 'reject']),
  plan: z.record(z.string(), z.json()).optional(),
  note: z.string().max(512).optional(),
});

export type ReviewDecisionDto = z.infer<typeof reviewDecisionSchema>;
