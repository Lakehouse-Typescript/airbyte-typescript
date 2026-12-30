import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

const option = (field_name) => ({ type: 'RequestOption', inject_into: 'request_parameter', field_name });
const errorHandler = (action, code = 413) => ({ type: 'DefaultErrorHandler', max_retries: 0,
  response_filters: [{ type: 'HttpResponseFilter', action, http_codes: [code] }] });
function source(fetcher, { retriever = {}, stream = {}, root = {}, options = {} } = {}) {
  return new DeclarativeManifestSource({ spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] }, ...root,
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' }, ...stream,
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } },
        ...retriever } }] }, { client: new HttpClient({ maxRetries: 0, fetcher }), ...options });
}
async function read(reader, mode = 'full_refresh') {
  const catalog = await reader.discover({});
  const messages = [];
  for await (const m of await reader.read({}, { streams: [{ stream: catalog.streams[0], sync_mode: mode,
    destination_sync_mode: 'append' }] })) messages.push(m);
  return messages.filter((m) => m.type === 'RECORD').map((m) => m.record.data);
}

test('reduces a rejected page size and preserves offset boundaries', async () => {
  const calls = [];
  const reader = source(async (input) => {
    const q = new URL(input).searchParams;
    const size = Number(q.get('limit')), offset = Number(q.get('offset') ?? 0);
    calls.push([size, offset]);
    if (size > 2) return Response.json({ message: 'Page too large' }, { status: 413 });
    return Response.json({ rows: Array.from({ length: Math.min(size, Math.max(0, 5 - offset)) }, (_, i) => ({ id: offset + i })) });
  }, { retriever: {
    requester: { type: 'HttpRequester', url: 'https://example.com/items', error_handler: errorHandler('REDUCE_PAGE_SIZE') },
    paginator: { type: 'DefaultPaginator', pagination_strategy: { type: 'OffsetIncrement', page_size: 8, inject_on_first_request: true },
      page_size_option: option('limit'), page_token_option: option('offset') },
    page_size_reduction: { type: 'PageSizeReduction', reduction_factor: 2, minimum_page_size: 1,
      backoff_seconds: 0, max_attempts: 4, reset_policy: 'NEVER' },
  } });
  assert.deepEqual((await read(reader)).map((r) => r.id), [0, 1, 2, 3, 4]);
  assert.deepEqual(calls, [[8, 0], [4, 0], [2, 0], [2, 2], [2, 4]]);
});

test('reduces page sizes injected into headers, forms and nested JSON bodies', async () => {
  for (const target of ['header', 'body_data', 'body_json']) {
    const calls = [];
    const injection = (name) => ({ type: 'RequestOption', inject_into: target,
      ...(target === 'body_json' ? { field_path: ['paging', name] } : { field_name: name }) });
    const body = target === 'body_data' ? { request_body_data: { query: 'items' } }
      : target === 'body_json' ? { request_body_json: { query: 'items' } } : {};
    const reader = source(async (_url, init) => {
      const values = target === 'header' ? new Headers(init.headers)
        : target === 'body_data' ? new URLSearchParams(init.body) : undefined;
      const json = target === 'body_json' ? JSON.parse(init.body) : undefined;
      const size = Number(json?.paging?.limit ?? values?.get('limit'));
      const offset = Number(json?.paging?.offset ?? values?.get('offset') ?? 0);
      if (target === 'body_data') assert.equal(values.get('query'), 'items');
      if (target === 'body_json') assert.equal(json.query, 'items');
      calls.push([size, offset]);
      if (size > 2) return Response.json({ message: 'Page too large' }, { status: 413 });
      return Response.json({ rows: Array.from({ length: Math.min(size, Math.max(0, 5 - offset)) }, (_, i) => ({ id: offset + i })) });
    }, { retriever: {
      requester: { type: 'HttpRequester', url: 'https://example.com/items', http_method: 'POST', ...body,
        error_handler: errorHandler('REDUCE_PAGE_SIZE') },
      paginator: { type: 'DefaultPaginator', pagination_strategy: { type: 'OffsetIncrement', page_size: 8, inject_on_first_request: true },
        page_size_option: injection('limit'), page_token_option: injection('offset') },
      page_size_reduction: { type: 'PageSizeReduction', reduction_factor: 2, minimum_page_size: 1,
        backoff_seconds: 0, max_attempts: 4, reset_policy: 'NEVER' },
    } });
    assert.deepEqual((await read(reader)).map((row) => row.id), [0, 1, 2, 3, 4], target);
    assert.deepEqual(calls, [[8, 0], [4, 0], [2, 0], [2, 2], [2, 4]], target);
  }
});

test('restores the configured page size after each successful page when requested', async () => {
  const calls = [];
  const reader = source(async (input) => {
    const query = new URL(input).searchParams;
    const size = Number(query.get('limit')), offset = Number(query.get('offset') ?? 0);
    calls.push([size, offset]);
    if (size > 4) return Response.json({ message: 'Page too large' }, { status: 413 });
    return Response.json({ rows: Array.from({ length: Math.min(size, Math.max(0, 6 - offset)) },
      (_, index) => ({ id: offset + index })) });
  }, { retriever: {
    requester: { type: 'HttpRequester', url: 'https://example.com/items', error_handler: errorHandler('REDUCE_PAGE_SIZE') },
    paginator: { type: 'DefaultPaginator', pagination_strategy: { type: 'OffsetIncrement', page_size: 8, inject_on_first_request: true },
      page_size_option: option('limit'), page_token_option: option('offset') },
    page_size_reduction: { type: 'PageSizeReduction', reduction_factor: 2, minimum_page_size: 1,
      backoff_seconds: 0, reset_policy: 'AFTER_SUCCESSFUL_PAGE' },
  } });
  assert.deepEqual((await read(reader)).map((row) => row.id), [0, 1, 2, 3, 4, 5]);
  assert.deepEqual(calls, [[8, 0], [4, 0], [8, 4], [4, 4]]);
});

test('retries the minimum page size and reports exhausted reductions', async () => {
  const retriever = {
    requester: { type: 'HttpRequester', url: 'https://example.com/items', error_handler: errorHandler('REDUCE_PAGE_SIZE') },
    paginator: { type: 'DefaultPaginator', pagination_strategy: { type: 'OffsetIncrement', page_size: 4, inject_on_first_request: true },
      page_size_option: option('limit'), page_token_option: option('offset') },
    page_size_reduction: { type: 'PageSizeReduction', reduction_factor: 2, minimum_page_size: 1,
      backoff_seconds: 0, max_attempts: 2, retries_at_minimum_page_size: 1, failure_message: 'Reduce the requested fields.' },
  };
  const calls = [];
  const reader = source(async (input) => {
    const size = Number(new URL(input).searchParams.get('limit'));
    calls.push(size);
    return calls.length < 4 ? Response.json({ message: 'Too large' }, { status: 413 }) : Response.json({ rows: [] });
  }, { retriever });
  assert.deepEqual(await read(reader), []);
  assert.deepEqual(calls, [4, 2, 1, 1]);
  const rejected = source(async () => Response.json({ message: 'Too large' }, { status: 413 }), { retriever });
  await assert.rejects(read(rejected), /1 records per page.*Reduce the requested fields.*Too large/u);
  const limited = structuredClone(retriever);
  limited.page_size_reduction.max_attempts = 1;
  const limitedReader = source(async () => Response.json({ message: 'Too large' }, { status: 413 }), { retriever: limited });
  await assert.rejects(read(limitedReader), /2 records per page.*Reduce the requested fields/u);
});

test('splits rejected datetime windows without gaps or overlaps', async () => {
  const calls = [];
  const time = (n) => `2025-01-01T00:00:${String(n).padStart(2, '0')}Z`;
  const reader = source(async (input) => {
    const q = new URL(input).searchParams;
    const start = q.get('start'), end = q.get('end');
    calls.push([start, end]);
    const a = Date.parse(start), b = Date.parse(end);
    if (b - a > 3000) return Response.json({ message: 'Window too large' }, { status: 413 });
    const rows = [];
    for (let value = a; value <= b; value += 1000) rows.push({ date: new Date(value).toISOString().replace('.000Z', 'Z') });
    return Response.json({ rows });
  }, { stream: { incremental_sync: { type: 'DatetimeBasedCursor', cursor_field: 'date',
    datetime_format: '%Y-%m-%dT%H:%M:%SZ', start_datetime: time(0), end_datetime: time(7), step: 'PT8S', cursor_granularity: 'PT1S',
    start_time_option: option('start'), end_time_option: option('end') } }, retriever: {
    requester: { type: 'HttpRequester', url: 'https://example.com/items', error_handler: errorHandler('SPLIT_REQUEST_WINDOW') },
    request_window_splitting: { type: 'RequestWindowSplitting', min_split_window: 'PT1S' },
  } });
  assert.deepEqual((await read(reader, 'incremental')).map((r) => r.date), Array.from({ length: 8 }, (_, i) => time(i)));
  assert.deepEqual(calls, [[time(0), time(7)], [time(0), time(3)], [time(4), time(7)]]);
});

test('enforces fixed and moving API budgets across partitions', async () => {
  for (const policy of [
    { type: 'FixedWindowCallRatePolicy', call_limit: 2, period: 'PT0.02S' },
    { type: 'MovingWindowCallRatePolicy', rates: [{ limit: 2, interval: 'PT0.02S' }, { limit: 10, interval: 'PT0.1S' }] },
  ]) {
    const calls = [];
    const reader = source(async (input, init) => {
      calls.push({ url: String(input), at: Date.now(), header: new Headers(init.headers).get('x-plan') });
      return Response.json({ rows: [{ id: calls.length }] }, { headers: { 'ratelimit-remaining': '0' } });
    }, { root: { api_budget: { type: 'HTTPAPIBudget', policies: [{ ...policy, matchers: [{ method: 'GET',
      url_base: 'https://example.com', url_path_pattern: '^/items$', params: { kind: 'items' }, headers: { 'X-Plan': 'paid' }, weight: 2 }] }] } },
    retriever: { requester: { type: 'HttpRequester', url: 'https://example.com/items', request_parameters: { kind: 'items' },
      request_headers: { 'X-Plan': 'paid' } }, partition_router: { type: 'ListPartitionRouter', cursor_field: 'group', values: ['a', 'b'] } } });
    assert.equal((await read(reader)).length, 2);
    assert.equal(calls.length, 2);
    assert.ok(calls.every((call) => call.header === 'paid'));
    assert.ok(calls[1].at - calls[0].at >= 10, policy.type);
  }
});

test('uses custom error handlers and backoff with composite policies', async () => {
  let attempts = 0;
  const contexts = [];
  class Handler {
    maxRetries = 2;
    maxTime = 5;
    interpretResponse(context) { contexts.push(context.attemptCount); return { action: 'RETRY', message: 'try again' }; }
    backoffTime() { return 0; }
  }
  const reader = source(async () => ++attempts === 1 ? Response.json({ error: 'busy' }, { status: 409 })
    : Response.json({ rows: [{ id: 1 }] }), { retriever: { requester: { type: 'HttpRequester', url: 'https://example.com/items',
      error_handler: { type: 'CompositeErrorHandler', error_handlers: [{ type: 'CustomErrorHandler', class_name: 'Handler' }] } } },
    options: { customErrorHandlerClasses: new Map([['Handler', Handler]]) } });
  assert.deepEqual(await read(reader), [{ id: 1 }]);
  assert.deepEqual(contexts, [0]);
  assert.equal(attempts, 2);
});

test('splits a paginated read at the last cursor when a record limit is reached', async () => {
  const calls = [];
  const time = (n) => `2025-01-01T00:00:0${n}Z`;
  const reader = source(async (input) => {
    const q = new URL(input).searchParams;
    const start = q.get('start');
    calls.push(start);
    return Response.json({ rows: (start === time(0) ? [1, 2] : [3]).map((n) => ({ date: time(n) })) });
  }, { stream: { incremental_sync: { type: 'DatetimeBasedCursor', cursor_field: 'date',
    datetime_format: '%Y-%m-%dT%H:%M:%SZ', start_datetime: time(0), end_datetime: time(4),
    step: 'PT5S', cursor_granularity: 'PT1S', start_time_option: option('start'), end_time_option: option('end') } },
  retriever: { pagination_reset: { type: 'PaginationReset', action: 'SPLIT_USING_CURSOR',
    limits: { type: 'PaginationResetLimits', number_of_records: 2 } } } });
  assert.deepEqual((await read(reader, 'incremental')).map((row) => row.date), [time(1), time(2), time(3)]);
  assert.deepEqual(calls, [time(0), time(2)]);
});

test('rejects repeated resets and validates reset configuration', async () => {
  let calls = 0;
  const request = { type: 'HttpRequester', url: 'https://example.com/items', error_handler: errorHandler('RESET_PAGINATION') };
  const fetcher = async () => { calls += 1; return Response.json({}, { status: 413 }); };
  const reader = source(fetcher, { retriever: { requester: request, pagination_reset: { type: 'PaginationReset', action: 'RESET' } } });
  await assert.rejects(() => read(reader), /repeated RESET_PAGINATION/u);
  assert.equal(calls, 2);
  await assert.rejects(() => read(source(fetcher, { retriever: { requester: request } })), /no pagination_reset/u);
  await assert.rejects(() => read(source(fetcher, { retriever: {
    pagination_reset: { type: 'PaginationReset', action: 'RESET' },
  } })), /needs a RESET_PAGINATION/u);
  await assert.rejects(() => read(source(fetcher, { retriever: { requester: request,
    pagination_reset: { type: 'PaginationReset', action: 'SPLIT_USING_CURSOR' },
  } })), /requires a DatetimeBasedCursor/u);
});
