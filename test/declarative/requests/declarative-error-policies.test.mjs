import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

async function policy(errorHandler, options = {}) {
  let compiled;
  class CaptureClient extends HttpClient {
    async sendWithResult(_url, _init, requestOptions) {
      compiled = requestOptions.errorHandler;
      return { response: Response.json({ rows: [] }), ignored: false };
    }
  }
  const source = new DeclarativeManifestSource({ spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] }, streams: [{ type: 'DeclarativeStream', name: 'items',
      json_schema: { type: 'object' }, retriever: { type: 'SimpleRetriever',
        requester: { type: 'HttpRequester', url: 'https://example.com/items', error_handler: errorHandler },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } } }] },
  { client: new CaptureClient(), ...options });
  const catalog = await source.discover({});
  for await (const _ of await source.read({}, { streams: [{ stream: catalog.streams[0], sync_mode: 'full_refresh',
    destination_sync_mode: 'append' }] })) {}
  assert.ok(compiled);
  return compiled;
}

function response(status = 409, body = { message: 'busy' }, headers = {}) {
  return Response.json(body, { status, headers });
}
function defaultHandler(strategy) {
  return { type: 'DefaultErrorHandler', max_retries: 2,
    response_filters: [{ type: 'HttpResponseFilter', http_codes: [409], action: 'RETRY' }],
    backoff_strategies: [strategy] };
}

test('resolves backoff from configured values, response fields and headers', async (t) => {
  t.mock.method(Date, 'now', () => Date.parse('2025-01-01T00:00:00Z'));
  for (const [strategy, headers, body, expected] of [
    [{ type: 'ExponentialBackoffStrategy', factor: 0.001, jitter_range_in_seconds: 0 }, {}, {}, 4],
    [{ type: 'ConstantBackoffStrategy', backoff_time_in_seconds: 0.002, jitter_range_in_seconds: 0 }, {}, {}, 2],
    [{ type: 'WaitTimeFromResponse', wait_time_in_seconds: '{{ response.wait }}' }, {}, { wait: 0.003 }, 3],
    [{ type: 'WaitTimeFromHeader', header: 'Retry-After', regex: '(\\d+)' }, { 'retry-after': '5 seconds' }, {}, 5000],
    [{ type: 'WaitUntilTimeFromHeader', header: 'X-Reset', min_wait: 1 }, { 'x-reset': '2025-01-01T00:00:02Z' }, {}, 2000],
    [{ type: 'WaitUntilTimeFromHeader', header: 'X-Reset', min_wait: 1 }, {}, {}, 1000],
  ]) {
    const handler = await policy(defaultHandler(strategy));
    assert.deepEqual(await handler.resolve({ response: response(409, body, headers), attempt: 2 }),
      { action: 'RETRY', failureType: 'system_error', message: body.message ?? JSON.stringify(body),
        ...(expected === undefined ? {} : { backoffMs: expected }) });
  }
  const capped = await policy(defaultHandler({ type: 'WaitTimeFromResponse', wait_time_in_seconds: '{{ response.wait }}',
    max_waiting_time_in_seconds: 1 }));
  await assert.rejects(capped.resolve({ response: response(409, { wait: 2 }), attempt: 0 }), /longer than the connector is allowed/u);
  const fallback = await policy({ ...defaultHandler({ type: 'WaitTimeFromResponse', wait_time_in_seconds: '{{ response.wait }}' }),
    backoff_strategies: [{ type: 'WaitTimeFromResponse', wait_time_in_seconds: '{{ response.wait }}' },
      { type: 'ConstantBackoff', backoff_time_in_seconds: 0 }] });
  assert.equal((await fallback.resolve({ response: response(409, {}), attempt: 0 })).backoffMs, 0);
});

test('combines custom handlers, filters and network failures in order', async () => {
  const calls = [];
  class Handler {
    maxRetries = 2;
    maxTime = 5;
    interpretResponse(context) {
      calls.push([context.streamName, context.attemptCount, Boolean(context.response), context.error?.message]);
      return context.error ? { action: 'RETRY', failureType: 'transient_error' }
        : { action: 'FAIL', message: 'custom failure', failureType: 'system_error' };
    }
  }
  class Backoff {
    backoffTime(context) { assert.equal(context.streamName, 'items'); return 0; }
  }
  const handler = await policy({ type: 'CompositeErrorHandler', error_handlers: [
    { type: 'CustomErrorHandler', class_name: 'Handler', response_filters: [
      { type: 'HttpResponseFilter', action: 'IGNORE', error_message_contains: 'ignore me' },
    ] },
    { type: 'DefaultErrorHandler', max_retries: 2, backoff_strategies: [{ type: 'CustomBackoffStrategy', class_name: 'Backoff' }],
      response_filters: [{ type: 'HttpResponseFilter', action: 'SUCCESS', predicate: '{{ response.accepted }}' }] },
  ] }, { customErrorHandlerClasses: new Map([['Handler', Handler]]), customBackoffStrategyClasses: new Map([['Backoff', Backoff]]) });
  assert.equal((await handler.resolve({ response: response(400, { message: 'ignore me' }), attempt: 0 })).action, 'IGNORE');
  assert.equal((await handler.resolve({ response: response(400, { accepted: true }), attempt: 1 })).action, 'SUCCESS');
  assert.deepEqual(await handler.resolve({ error: new Error('offline'), attempt: 2 }),
    { action: 'RETRY', failureType: 'transient_error', backoffMs: 0 });
  assert.deepEqual(calls, [['items', 1, true, undefined], ['items', 2, false, 'offline']]);
  const fail = await policy({ type: 'CustomErrorHandler', class_name: 'Handler' },
    { customErrorHandlerClasses: new Map([['Handler', Handler]]) });
  assert.deepEqual(await fail.resolve({ response: response(400), attempt: 0 }),
    { action: 'FAIL', message: 'custom failure', failureType: 'system_error' });
});

test('validates error policies and custom components', async () => {
  for (const [definition, error] of [
    [{ type: 'CompositeErrorHandler', error_handlers: [] }, /non-empty array/u],
    [{ type: 'CustomErrorHandler', class_name: 'missing' }, /is not loaded/u],
    [{ type: 'Other' }, /unsupported error handler/u],
    [defaultHandler({ type: 'WaitTimeFromHeader', header: 'retry-after', regex: '[' }), /valid regular expression/u],
    [defaultHandler({ type: 'ConstantBackoff', backoff_time_in_seconds: -1 }), /non-negative finite number/u],
    [defaultHandler({ type: 'Other' }), /unsupported backoff strategy/u],
    [{ type: 'DefaultErrorHandler', response_filters: [{ action: 'FAIL' }] }, /must define http_codes/u],
  ]) await assert.rejects(policy(definition), error);
  class Invalid { interpretResponse() { return { action: 'UNKNOWN' }; } }
  const handler = await policy({ type: 'CustomErrorHandler', class_name: 'Invalid' },
    { customErrorHandlerClasses: new Map([['Invalid', Invalid]]) });
  await assert.rejects(handler.resolve({ response: response(), attempt: 0 }), /unsupported/u);
});

test('defers custom failures and rate limits until later handlers have had a chance', async () => {
  let action = 'FAIL';
  class Handler {
    interpretResponse() { return { action, message: 'custom result', failureType: 'transient_error' }; }
  }
  const options = { customErrorHandlerClasses: new Map([['Handler', Handler]]) };
  const custom = { type: 'CustomErrorHandler', class_name: 'Handler' };
  const fallback = { type: 'DefaultErrorHandler', response_filters: [
    { type: 'HttpResponseFilter', action: 'IGNORE', http_codes: [400] },
  ] };
  const composite = await policy({ type: 'CompositeErrorHandler', error_handlers: [custom, fallback] }, options);
  const standalone = await policy(custom, options);
  for (action of ['FAIL', 'RATE_LIMITED', 'REFRESH_TOKEN_THEN_RETRY']) {
    assert.equal((await composite.resolve({ response: response(400), attempt: 0 })).action, 'IGNORE');
    const expected = { action, message: 'custom result', failureType: 'transient_error' };
    assert.deepEqual(await standalone.resolve({ response: response(400), attempt: 0 }), expected);
    assert.deepEqual(await standalone.resolve({ error: new Error('offline'), attempt: 0 }), expected);
  }
  action = 'RETRY';
  assert.equal((await composite.resolve({ response: response(400), attempt: 0 })).action, 'RETRY');
  action = 'FAIL';
  await assert.rejects(async () => {
    class Invalid { interpretResponse() { return { action: 'FAIL', failureType: 'unknown' }; } }
    const handler = await policy(custom, { customErrorHandlerClasses: new Map([['Handler', Invalid]]) });
    await handler.resolve({ response: response(400), attempt: 0 });
  }, /failureType unknown is unsupported/u);
});
