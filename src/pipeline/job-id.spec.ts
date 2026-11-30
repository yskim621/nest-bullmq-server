import {
  buildCallbackJobId,
  buildStepJobId,
  parseStepJobId,
} from './job-id.js';

describe('step job id', () => {
  it('builds <stepId>_<epoch>', () => {
    expect(buildStepJobId('step-1', 3)).toBe('step-1_3');
  });

  it('round-trips', () => {
    expect(parseStepJobId(buildStepJobId('abc-def', 12))).toEqual({
      stepId: 'abc-def',
      epoch: 12,
    });
  });

  it('splits on the last underscore', () => {
    expect(parseStepJobId('x_y_2')).toEqual({ stepId: 'x_y', epoch: 2 });
  });

  it.each(['abc', 'a_', '_1', 'a_-1', 'a_1.5'])(
    'returns null for %s',
    (jobId) => {
      expect(parseStepJobId(jobId)).toBeNull();
    },
  );
});

describe('buildCallbackJobId', () => {
  it('prefixes with cb_', () => {
    expect(buildCallbackJobId('req-9')).toBe('cb_req-9');
  });
});
