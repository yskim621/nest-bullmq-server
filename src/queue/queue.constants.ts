export const QUEUE_NAMES = {
  ANALYZE: 'video-analyze',
  PLAN: 'video-plan',
  REVIEW: 'video-review',
  RENDER: 'video-render',
  PUBLISH: 'video-publish',
  NOTIFY: 'video-notify',
  MAINTENANCE: 'video-maintenance',
} as const;

export type QueueName = (typeof QUEUE_NAMES)[keyof typeof QUEUE_NAMES];

export const STEP_QUEUES: readonly QueueName[] = [
  QUEUE_NAMES.ANALYZE,
  QUEUE_NAMES.PLAN,
  QUEUE_NAMES.REVIEW,
  QUEUE_NAMES.RENDER,
  QUEUE_NAMES.PUBLISH,
  QUEUE_NAMES.NOTIFY,
];

export const JOB_NAMES = {
  STEP: 'step',
  APPLY_CALLBACK: 'apply-callback',
  RECONCILE: 'reconcile',
  STALE_LEASE: 'stale-lease',
  CALLBACK_TIMEOUT: 'callback-timeout',
  RETENTION: 'retention',
} as const;
