import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpClient, HttpRequestError, PageSizeReductionRequiredError, PaginationResetRequiredError,
  RequestWindowSplitRequiredError } from '../../dist/connectors/http.js';
import { ConfigurationError, SyncError } from '../../dist/core/errors.js';

const url = 'https://example.com/items';
const handler = (action, options = {}) => ({ maxRetries: 1, maxTimeMs: 1000,
  resolve: () => ({ action, backoffMs: 0, message: 'Fixture rejection', failureType: 'config_error', ...options }) });

test('handles explicit response actions and releases each response', async () => {
  for (const [action, ErrorType] of [['FAIL', HttpRequestError], ['REDUCE_PAGE_SIZE', PageSizeReductionRequiredError],
    ['RESET_PAGINATION', PaginationResetRequiredError], ['SPLIT_REQUEST_WINDOW', RequestWindowSplitRequiredError]]) {
    let cancelled = 0;
    const client = new HttpClient({ fetcher: async () => new Response(new ReadableStream({
      start(controller) { controller.enqueue(new Uint8Array([1])); }, cancel() { cancelled++; },
    }), { status: 400 }) });
    await assert.rejects(client.send(url, {}, { errorHandler: handler(action) }), (error) =>
      error instanceof ErrorType && error.message === 'Fixture rejection');
    assert.equal(cancelled, 1, action);
  }
  const ignored = await new HttpClient({ fetcher: async () => new Response('ignored', { status: 400 }) })
    .sendWithResult(url, {}, { errorHandler: handler('IGNORE') });
  assert.equal(ignored.ignored, true);
});

test('handles network errors through the configured response policy', async () => {
  const failure = new Error('offline');
  const client = new HttpClient({ fetcher: async () => { throw failure; } });
  const ignored = await client.sendWithResult(url, {}, { errorHandler: handler('IGNORE') });
  assert.equal(ignored.ignored, true);
  assert.equal(ignored.response.status, 204);
  for (const [action, ErrorType] of [['FAIL', HttpRequestError], ['RESET_PAGINATION', PaginationResetRequiredError],
    ['SPLIT_REQUEST_WINDOW', RequestWindowSplitRequiredError]]) {
    await assert.rejects(client.send(url, {}, { errorHandler: handler(action) }), (error) =>
      error instanceof ErrorType && error.cause === failure, action);
  }
  let limited = 0;
  await assert.rejects(client.send(url, {}, { errorHandler: { ...handler('RATE_LIMITED'), maxRetries: 0 },
    onRateLimited(_url, _init, response) { assert.equal(response, undefined); limited++; } }), /Fixture rejection/u);
  assert.equal(limited, 1);
  await assert.rejects(client.send(url, {}, { errorHandler: handler('RETRY', { backoffMs: 2000 }) }), /retry time limit/u);
});

test('refreshes authentication once and classifies repeated rejection', async () => {
  for (const refreshFails of [false, true]) {
    let calls = 0, refreshes = 0;
    const client = new HttpClient({ fetcher: async () => { calls++; return new Response(null, { status: 401 }); } });
    await assert.rejects(client.send(url, {}, { errorHandler: handler('REFRESH_TOKEN_THEN_RETRY'),
      refreshAuthentication() { refreshes++; if (refreshFails) throw new Error('temporary failure'); } }), (error) =>
      error instanceof SyncError && error.failureType === (refreshFails ? 'transient_error' : 'config_error')
        && /limited to one attempt/u.test(error.message));
    assert.equal(calls, 2);
    assert.equal(refreshes, 1);
  }
});

test('preserves configuration failures from token refresh', async () => {
  const client = new HttpClient({ fetcher: async () => new Response(null, { status: 401 }) });
  for (const failure of [new ConfigurationError('invalid credentials'),
    new SyncError('invalid credentials', undefined, 'config_error'), new HttpRequestError('denied', 400)]) {
    await assert.rejects(client.send(url, {}, { errorHandler: handler('REFRESH_TOKEN_THEN_RETRY'),
      refreshAuthentication() { throw failure; } }), (error) => failure instanceof HttpRequestError
      ? error instanceof SyncError && error.failureType === 'config_error' && error.cause === failure
      : error === failure);
  }
});

test('uses refreshed credentials when a failed request is retried', async () => {
  let token = 'old', attempts = 0, refreshes = 0;
  const client = new HttpClient({ fetcher: async (_url, init) => {
    assert.equal(new Headers(init.headers).get('authorization'), 'Bearer ' + token);
    if (++attempts === 1) throw new Error('connection closed');
    return Response.json({ ok: true });
  } });
  const response = await client.send(url, {}, { errorHandler: handler('REFRESH_TOKEN_THEN_RETRY'),
    prepareAttempt(_url, init) { return { ...init, headers: { authorization: 'Bearer ' + token } }; },
    refreshAuthentication(_url, _init, response) { assert.equal(response, undefined); refreshes++; token = 'new'; } });
  assert.deepEqual(await response.json(), { ok: true });
  assert.equal(refreshes, 1);
});
