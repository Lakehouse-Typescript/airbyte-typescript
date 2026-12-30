import assert from 'node:assert/strict';
import test from 'node:test';
import { ErrorHandlerWithRateLimiter } from '../../dist/connectors/intercom/components.js';

test('Intercom classifies responses and honors rate limit headers', (t) => {
  t.mock.timers.enable({ apis: ['Date'], now: new Date('2026-01-01T00:00:00Z') });
  const handler = new ErrorHandlerWithRateLimiter({});
  const context = (status, headers = {}) => ({ response: new Response('', { status, headers }) });
  assert.deepEqual(handler.interpretResponse({}), { action: 'RETRY', failureType: 'transient_error' });
  assert.deepEqual(handler.interpretResponse(context(200)), { action: 'SUCCESS' });
  assert.deepEqual(handler.interpretResponse(context(403)), { action: 'FAIL', failureType: 'config_error' });
  assert.deepEqual(handler.interpretResponse(context(429)), { action: 'RATE_LIMITED', failureType: 'transient_error' });
  assert.equal(handler.backoffTime(context(429, { 'retry-after': '2.5' })), 2.5);
  assert.equal(handler.backoffTime(context(429, { 'retry-after': 'Thu, 01 Jan 2026 00:00:03 GMT' })), 3);
  assert.equal(handler.backoffTime(context(429, { 'x-ratelimit-reset': '1767225605' })), 5);
  assert.equal(handler.backoffTime(context(429, { 'x-ratelimit-reset': 'bad' })), undefined);
  assert.equal(handler.backoffTime(context(429)), undefined);
  assert.equal(handler.backoffTime(context(500)), undefined);
  assert.equal(handler.backoffTime({}), undefined);
});
