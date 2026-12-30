import assert from 'node:assert/strict';
import { setImmediate } from 'node:timers/promises';
import test from 'node:test';
import { HttpClient, HttpRequestError } from '../../dist/connectors/http.js';

const timerLimit = 2_147_483_647;

test('Retry-After takes precedence over the generated backoff cap', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  let calls = 0;
  const client = new HttpClient({ maxRetries: 1, retryMaxDelayMs: 1_000, fetcher: async () => {
    calls += 1;
    return new Response(null, calls === 1
      ? { status: 429, headers: { 'retry-after': '2147484' } }
      : { status: 200 });
  } });
  const result = client.send('https://example.com/items');
  await setImmediate();
  t.mock.timers.tick(timerLimit);
  await setImmediate();
  assert.equal(calls, 1);
  t.mock.timers.tick(353);
  assert.equal((await result).status, 200);
  assert.equal(calls, 2);
});

test('Long HTTP retry delays do not overflow Node timers', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  let calls = 0;
  const client = new HttpClient({ fetcher: async () => {
    calls += 1;
    return new Response(null, { status: calls === 1 ? 429 : 200 });
  } });
  const result = client.send('https://example.com/items', {}, {
    errorHandler: { maxRetries: 1, maxTimeMs: Infinity,
      resolve: () => ({ action: 'RATE_LIMITED', backoffMs: timerLimit + 5 }) },
  });
  await setImmediate();
  assert.equal(calls, 1);
  t.mock.timers.tick(timerLimit);
  await setImmediate();
  assert.equal(calls, 1);
  t.mock.timers.tick(4);
  await setImmediate();
  assert.equal(calls, 1);
  t.mock.timers.tick(1);
  assert.equal((await result).status, 200);
  assert.equal(calls, 2);
});

test('Long HTTP retry delays remain cancellable', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const controller = new AbortController();
  let calls = 0;
  const client = new HttpClient({ fetcher: async () => {
    calls += 1;
    return new Response(null, { status: 429 });
  } });
  const result = client.send('https://example.com/items', { signal: controller.signal }, {
    errorHandler: { maxRetries: 1, maxTimeMs: Infinity,
      resolve: () => ({ action: 'RATE_LIMITED', backoffMs: timerLimit + 5 }) },
  });
  const rejected = assert.rejects(result, /Cancelled/u);
  await setImmediate();
  controller.abort(new Error('Cancelled'));
  await rejected;
  t.mock.timers.tick(timerLimit);
  assert.equal(calls, 1);
});

test('Rejects request timeouts that exceed the Node timer limit', () => {
  assert.throws(() => new HttpClient({ timeoutMs: timerLimit + 1 }), /timeoutMs/u);
  assert.doesNotThrow(() => new HttpClient({ timeoutMs: timerLimit }));
});

test('Does not start a retry after the retry budget expires while waiting', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 1_000 });
  let calls = 0;
  const client = new HttpClient({ fetcher: async () => {
    calls += 1;
    return new Response(null, { status: 429 });
  } });
  const result = client.send('https://example.com/items', {}, {
    errorHandler: { maxRetries: 1, maxTimeMs: 20,
      resolve: () => ({ action: 'RATE_LIMITED', backoffMs: 10, failureType: 'transient_error' }) },
  });
  const rejected = assert.rejects(result, (error) => error instanceof HttpRequestError
    && error.statusCode === 429 && /retry time limit/u.test(error.message));
  await setImmediate();
  t.mock.timers.tick(30);
  await rejected;
  assert.equal(calls, 1);
});

test('Releases concurrency when the retry budget expires in the queue', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 1_000 });
  let calls = 0;
  let acquisitions = 0;
  let releaseQueued;
  let finishAcquisition;
  const queued = new Promise((resolve) => { finishAcquisition = resolve; });
  const limiter = { async acquire() {
    acquisitions += 1;
    if (acquisitions === 1) return () => {};
    await queued;
    return () => { releaseQueued = true; };
  } };
  const client = new HttpClient({ fetcher: async () => {
    calls += 1;
    return new Response(null, { status: 429 });
  } });
  const result = client.send('https://example.com/items', {}, {
    concurrencyLimiter: limiter,
    errorHandler: { maxRetries: 1, maxTimeMs: 20,
      resolve: () => ({ action: 'RATE_LIMITED', backoffMs: 10 }) },
  });
  const rejected = assert.rejects(result, /retry time limit/u);
  await setImmediate();
  t.mock.timers.tick(10);
  await setImmediate();
  assert.equal(acquisitions, 2);
  t.mock.timers.tick(30);
  finishAcquisition();
  await rejected;
  assert.equal(releaseQueued, true);
  assert.equal(calls, 1);
});
