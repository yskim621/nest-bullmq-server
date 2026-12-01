import { Logger } from '@nestjs/common';
import { FailureClass, StepName } from '../generated/prisma/enums.js';
import { DeadLetterAlert } from './alert.types.js';
import { WebhookAlertSink } from './webhook-alert.sink.js';

const URL = 'https://hooks.example.com/alerts';
const event: DeadLetterAlert = {
  jobId: 'job-1',
  tenantId: 'acme',
  stepId: 'step-1',
  stepName: StepName.PLAN,
  epoch: 2,
  attempt: 4,
  failureClass: FailureClass.TRANSIENT,
  error: 'simulated transient failure in PLAN',
  at: new Date('2026-01-01T00:00:00.000Z'),
};

describe('WebhookAlertSink', () => {
  const fetchMock = vi.fn();
  let errorSpy: ReturnType<typeof vi.spyOn>;

  beforeEach(() => {
    fetchMock.mockReset();
    vi.stubGlobal('fetch', fetchMock);
    errorSpy = vi.spyOn(Logger.prototype, 'error').mockImplementation(() => {});
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    errorSpy.mockRestore();
  });

  it('POSTs a JSON { text } body describing the dead letter to the configured url', async () => {
    fetchMock.mockResolvedValue({ ok: true, status: 200 });

    await new WebhookAlertSink(URL).deadLetter(event);

    expect(fetchMock).toHaveBeenCalledTimes(1);
    const [url, init] = fetchMock.mock.calls[0];
    expect(url).toBe(URL);
    expect(init).toMatchObject({
      method: 'POST',
      headers: { 'content-type': 'application/json' },
    });
    expect(JSON.parse(init.body)).toEqual({
      text: '[DEAD_LETTER] job=job-1 tenant=acme step=PLAN#2/4 TRANSIENT: simulated transient failure in PLAN',
    });
    expect(errorSpy).not.toHaveBeenCalled();
  });

  it('resolves and logs an error on a non-2xx response', async () => {
    fetchMock.mockResolvedValue({ ok: false, status: 500 });

    await expect(
      new WebhookAlertSink(URL).deadLetter(event),
    ).resolves.toBeUndefined();

    expect(errorSpy).toHaveBeenCalledTimes(1);
    expect(String(errorSpy.mock.calls[0][0])).toContain('500');
  });

  it('resolves and logs an error when fetch rejects', async () => {
    fetchMock.mockRejectedValue(new Error('ECONNREFUSED'));

    await expect(
      new WebhookAlertSink(URL).deadLetter(event),
    ).resolves.toBeUndefined();

    expect(errorSpy).toHaveBeenCalledTimes(1);
    expect(String(errorSpy.mock.calls[0][0])).toContain('ECONNREFUSED');
  });
});
