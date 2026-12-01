import { StepName } from '../generated/prisma/enums.js';
import { callbackTag, jobTag } from './log-tag.js';

describe('jobTag', () => {
  it('renders only the job when no step is given', () => {
    expect(jobTag({ jobId: 'job-1' })).toBe('[job=job-1]');
  });

  it('renders step name, epoch and attempt when given', () => {
    expect(
      jobTag({
        jobId: 'job-1',
        stepName: StepName.RENDER,
        epoch: 2,
        attempt: 3,
      }),
    ).toBe('[job=job-1 step=RENDER#2/3]');
  });

  it('omits attempt when only name and epoch are known', () => {
    expect(jobTag({ jobId: 'job-1', stepName: StepName.PLAN, epoch: 1 })).toBe(
      '[job=job-1 step=PLAN#1]',
    );
  });
});

describe('callbackTag', () => {
  it('renders the provider request id', () => {
    expect(callbackTag('req-1')).toBe('[cb=req-1]');
  });
});
