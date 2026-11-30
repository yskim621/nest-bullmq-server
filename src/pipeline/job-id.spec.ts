import {
  buildCallbackJobId,
  buildStepJobId,
  parseStepJobId,
} from './job-id.js';

describe('step job id', () => {
  it('builds <stepId>:<epoch>', () => {
    expect(buildStepJobId('step-1', 3)).toBe('step-1:3');
  });

  it('round-trips', () => {
    expect(parseStepJobId(buildStepJobId('abc-def', 12))).toEqual({
      stepId: 'abc-def',
      epoch: 12,
    });
  });

  it.each(['abc', 'a:b', ':1', 'a:', 'a:1:2', 'a:-1', 'a:1.5'])(
    'returns null for %s',
    (jobId) => {
      expect(parseStepJobId(jobId)).toBeNull();
    },
  );
});

describe('buildCallbackJobId', () => {
  it('prefixes with cb:', () => {
    expect(buildCallbackJobId('req-9')).toBe('cb:req-9');
  });
});
