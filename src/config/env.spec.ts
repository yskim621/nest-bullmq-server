import { loadConfig } from './env.js';

const base = { DATABASE_URL: 'mysql://u:p@h/db' };

describe('loadConfig', () => {
  it('fills design defaults when only DATABASE_URL is given', () => {
    const config = loadConfig(base);

    expect(config.PORT).toBe(3200);
    expect(config.QUEUE_PREFIX).toBe('nq');
    expect(config.APP_ROLE).toBe('all');
    expect(config.LEASE_MS).toBe(30000);
    expect(config.ATTEMPTS_ANALYZE).toBe(4);
    expect(config.CONCURRENCY_RENDER).toBe(8);
    expect(config.DATABASE_URL).toBe('mysql://u:p@h/db');
  });

  it('fills resilience defaults', () => {
    const config = loadConfig(base);

    expect(config.TENANT_MAX_ACTIVE).toBe(2);
    expect(config.TENANT_DEFER_MS).toBe(1000);
    expect(config.RATE_LIMIT_PAUSE_MS).toBe(5000);
    expect(config.CONCURRENCY_REVIEW).toBe(4);
    expect(config.ATTEMPTS_REVIEW).toBe(4);
    expect(config.RATE_LIMIT_ANALYZE_MAX).toBe(10);
    expect(config.RATE_LIMIT_PLAN_MAX).toBe(20);
    expect(config.RATE_LIMIT_REVIEW_MAX).toBe(50);
    expect(config.RATE_LIMIT_RENDER_MAX).toBe(5);
    expect(config.RATE_LIMIT_PUBLISH_MAX).toBe(10);
    expect(config.RATE_LIMIT_NOTIFY_MAX).toBe(20);
    expect(config.RATE_LIMIT_ANALYZE_DURATION_MS).toBe(1000);
    expect(config.RATE_LIMIT_PLAN_DURATION_MS).toBe(1000);
    expect(config.RATE_LIMIT_REVIEW_DURATION_MS).toBe(1000);
    expect(config.RATE_LIMIT_RENDER_DURATION_MS).toBe(1000);
    expect(config.RATE_LIMIT_PUBLISH_DURATION_MS).toBe(1000);
    expect(config.RATE_LIMIT_NOTIFY_DURATION_MS).toBe(1000);
    expect(config.ALERT_WEBHOOK_URL).toBeUndefined();
  });

  it('treats an empty ALERT_WEBHOOK_URL as unset', () => {
    expect(loadConfig({ ...base, ALERT_WEBHOOK_URL: '' }).ALERT_WEBHOOK_URL).toBeUndefined();
  });

  it('accepts a valid ALERT_WEBHOOK_URL and rejects a malformed one', () => {
    expect(
      loadConfig({ ...base, ALERT_WEBHOOK_URL: 'https://hooks.example.com/x' }).ALERT_WEBHOOK_URL,
    ).toBe('https://hooks.example.com/x');
    expect(() => loadConfig({ ...base, ALERT_WEBHOOK_URL: 'not a url' })).toThrow();
  });

  it('defaults WORKER_ID to hostname:pid', () => {
    const config = loadConfig(base);

    expect(config.WORKER_ID).toMatch(/^.+:\d+$/);
  });

  it('coerces numeric strings', () => {
    const config = loadConfig({ ...base, PORT: '4000', LEASE_MS: '500' });

    expect(config.PORT).toBe(4000);
    expect(config.LEASE_MS).toBe(500);
  });

  it('throws on invalid APP_ROLE', () => {
    expect(() => loadConfig({ ...base, APP_ROLE: 'x' })).toThrow();
  });

  it('throws on non-positive LEASE_MS', () => {
    expect(() => loadConfig({ ...base, LEASE_MS: '-1' })).toThrow();
  });

  it('throws when DATABASE_URL is missing', () => {
    expect(() => loadConfig({})).toThrow();
  });
});
