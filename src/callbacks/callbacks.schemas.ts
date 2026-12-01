import { z } from 'zod';

export const renderCallbackSchema = z.object({
  providerRequestId: z.string().min(1).max(191),
  status: z.enum(['succeeded', 'failed']),
  outputUrl: z.url().optional(),
  error: z.string().optional(),
});

export type RenderCallback = z.infer<typeof renderCallbackSchema>;
