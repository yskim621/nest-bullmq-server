import { loadConfig } from './env.js';

describe('loadConfig', () => {
  it('fills design defaults when only DATABASE_URL is given', () => {
    const config = loadConfig({ DATABASE_URL: 'mysql://u:p@h/db' });

    expect(config.PORT).toBe(3200);
    expect(config.QUEUE_PREFIX).toBe('nq');
    expect(config.APP_ROLE).toBe('all');
    expect(config.LEASE_MS).toBe(30000);
    expect(config.ATTEMPTS_ANALYZE).toBe(4);
    expect(config.CONCURRENCY_RENDER).toBe(8);
    expect(config.DATABASE_URL).toBe('mysql://u:p@h/db');
  });

  it('defaults WORKER_ID to hostname:pid', () => {
    const config = loadConfig({ DATABASE_URL: 'mysql://u:p@h/db' });

    expect(config.WORKER_ID).toMatch(/^.+:\d+$/);
  });

  it('coerces numeric strings', () => {
    const config = loadConfig({ DATABASE_URL: 'mysql://u:p@h/db', PORT: '4000', LEASE_MS: '500' });

    expect(config.PORT).toBe(4000);
    expect(config.LEASE_MS).toBe(500);
  });

  it('throws on invalid APP_ROLE', () => {
    expect(() => loadConfig({ DATABASE_URL: 'mysql://u:p@h/db', APP_ROLE: 'x' })).toThrow();
  });

  it('throws on non-positive LEASE_MS', () => {
    expect(() => loadConfig({ DATABASE_URL: 'mysql://u:p@h/db', LEASE_MS: '-1' })).toThrow();
  });

  it('throws when DATABASE_URL is missing', () => {
    expect(() => loadConfig({})).toThrow();
  });
});
