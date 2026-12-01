import { Logger } from '@nestjs/common';
import { FailureClass, StepName } from '../generated/prisma/enums.js';
import { formatDeadLetterAlert } from './alert.types.js';
import { LogAlertSink } from './log-alert.sink.js';

describe('LogAlertSink', () => {
  it('warns with the formatted dead-letter line', async () => {
    const warnSpy = vi
      .spyOn(Logger.prototype, 'warn')
      .mockImplementation(() => {});
    const event = {
      jobId: 'job-9',
      tenantId: 'default',
      stepId: 'step-9',
      stepName: StepName.RENDER,
      epoch: 1,
      attempt: 1,
      failureClass: FailureClass.PERMANENT,
      error: 'provider reported failure',
      at: new Date(),
    };

    await new LogAlertSink().deadLetter(event);

    expect(warnSpy).toHaveBeenCalledWith(formatDeadLetterAlert(event));
    expect(formatDeadLetterAlert(event)).toBe(
      '[DEAD_LETTER] job=job-9 tenant=default step=RENDER#1/1 PERMANENT: provider reported failure',
    );
    warnSpy.mockRestore();
  });
});
