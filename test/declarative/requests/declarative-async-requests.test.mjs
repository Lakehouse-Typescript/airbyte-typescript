import assert from 'node:assert/strict';
import { setImmediate } from 'node:timers/promises';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

const requester = (path, extra = {}) => ({ type: 'HttpRequester', url: 'https://example.com/' + path, ...extra });

function source(fetcher, retriever = {}, options = {}) {
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' }, retriever: {
      type: 'AsyncRetriever', creation_requester: requester('create', { http_method: 'POST' }),
      polling_requester: requester('poll/{{ creation_response.id }}'),
      download_requester: requester('download/{{ download_target }}'),
      abort_requester: requester('abort', { http_method: 'POST' }), delete_requester: requester('delete', { http_method: 'DELETE' }),
      status_extractor: { type: 'DpathExtractor', field_path: ['status'] },
      download_target_extractor: { type: 'DpathExtractor', field_path: ['targets'] },
      status_mapping: { running: ['running'], completed: ['done'], failed: ['failed'], timeout: ['timeout'], skipped: ['skip'] },
      record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } },
      ...retriever,
    } }],
  }, { client: new HttpClient({ maxRetries: 0, fetcher }), ...options });
}

async function read(reader, config = {}) {
  const catalog = await reader.discover(config);
  const records = [];
  for await (const message of await reader.read(config, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') records.push(message.record.data);
  }
  return records;
}

async function drive(t, operation, step = 5_000) {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  let settled = false;
  const result = operation().then((value) => ({ value }), (error) => ({ error })).finally(() => { settled = true; });
  for (let i = 0; !settled && i < 200; i++) {
    await setImmediate();
    t.mock.timers.tick(step);
  }
  assert.equal(settled, true, 'async request did not settle');
  const outcome = await result;
  if ('error' in outcome) throw outcome.error;
  return outcome.value;
}

test('passes creation and polling data through custom, authenticated requesters', async (t) => {
  const calls = [];
  class Create {
    getUrl(context) { assert.equal(context.streamName, 'items creation_requester'); return new URL('https://example.com/create'); }
    getMethod() { return 'POST'; }
    getRequestParams() { return { tag: ['a', 'b'] }; }
    getRequestHeaders() { return { 'X-Custom': 'value' }; }
    getRequestBodyJson(context) { return { count: context.configuration.count }; }
  }
  const reader = source(async (url, init) => {
    const parsed = new URL(url), headers = new Headers(init.headers);
    calls.push(parsed.pathname);
    if (parsed.pathname === '/create') {
      assert.equal(init.method, 'POST');
      assert.deepEqual(parsed.searchParams.getAll('tag'), ['a', 'b']);
      assert.equal(parsed.searchParams.get('fixed'), 'yes');
      assert.equal(headers.get('x-custom'), 'value');
      assert.equal(headers.get('authorization'), 'Bearer token');
      assert.deepEqual(JSON.parse(init.body), { count: 2 });
      return Response.json({ id: 'job-1' });
    }
    if (parsed.pathname === '/poll/job-1') {
      assert.equal(headers.get('content-type'), 'application/x-www-form-urlencoded');
      assert.equal(String(init.body), 'job=job-1');
      return Response.json({ status: 'DONE', id: 'result' });
    }
    if (parsed.pathname === '/targets/result') return Response.json({ targets: ['a', 'b'] });
    if (parsed.pathname.startsWith('/download/')) return Response.json({ rows: [{ id: parsed.pathname.split('/').at(-1) }] });
    if (parsed.pathname === '/delete/job-1/b') return Response.json({});
    assert.fail('Unexpected request ' + parsed.pathname);
  }, {
    creation_requester: { type: 'CustomRequester', class_name: 'Create', request_parameters: { fixed: 'yes' },
      authenticator: { type: 'BearerAuthenticator', api_token: '{{ config.token }}' } },
    polling_requester: requester('poll/{{ creation_response.id }}', { http_method: 'POST',
      request_body_data: { job: '{{ creation_response.id }}' } }),
    download_target_requester: requester('targets/{{ polling_response.id }}'),
    delete_requester: requester('delete/{{ creation_response.id }}/{{ download_target }}', { http_method: 'DELETE' }),
  }, { customRequesterClasses: new Map([['Create', Create]]) });
  assert.deepEqual(await drive(t, () => read(reader, { token: 'token', count: 2 })), [{ id: 'a' }, { id: 'b' }]);
  assert.deepEqual(calls, ['/create', '/poll/job-1', '/targets/result', '/download/a', '/download/b', '/delete/job-1/b']);
});

for (const [status, targets, expected] of [['skip', ['unused'], ['/create', '/poll/job', '/delete']],
  ['done', [], ['/create', '/poll/job', '/delete']]]) {
  test(`cleans up a ${status} job with no downloads`, async (t) => {
    const calls = [];
    const reader = source(async (url) => {
      const path = new URL(url).pathname;
      calls.push(path);
      if (path === '/poll/job') return Response.json({ status, targets });
      return Response.json({ id: 'job' });
    });
    assert.deepEqual(await drive(t, () => read(reader)), []);
    assert.deepEqual(calls, expected);
  });
}

test('aborts and deletes jobs with missing or unknown statuses', async (t) => {
  for (const [status, error] of [[undefined, /returned no status/u], ['other', /unmapped async job status/u]]) {
    const calls = [];
    const reader = source(async (url) => {
      const path = new URL(url).pathname;
      calls.push(path);
      return Response.json(path.startsWith('/poll/') ? { status } : { id: 'job' });
    });
    await assert.rejects(drive(t, () => read(reader)), error);
    assert.deepEqual(calls, ['/create', '/poll/job', '/abort', '/delete']);
    t.mock.timers.reset();
  }
});

test('rejects ambiguous status mappings and retries creation failures', async (t) => {
  const invalid = source(async () => assert.fail('No request expected'), { status_mapping: {
    running: ['running'], completed: [' RUNNING '], failed: [], timeout: [],
  } });
  await assert.rejects(read(invalid), /mapped to both running and completed/u);
  let attempts = 0;
  const reader = source(async () => { attempts++; return new Response('unavailable', { status: 400 }); });
  await assert.rejects(drive(t, () => read(reader)), /unavailable/u);
  assert.equal(attempts, 3);
});

test('rejects custom request values that conflict with configured values or authentication', async () => {
  class Request {
    getUrl() { return 'https://example.com/create'; }
    getMethod() { return 'POST'; }
  }
  class Params extends Request { getRequestParams() { return { key: 'custom' }; } }
  class HeadersRequest extends Request { getRequestHeaders() { return { Authorization: 'custom' }; } }
  class Json extends Request { getRequestBodyJson() { return { value: 1 }; } }
  class Form extends Request { getRequestBodyData() { return { value: 1 }; } }
  for (const [Custom, extra, error] of [
    [Params, { request_parameters: { key: 'configured' } }, /parameters conflict/u],
    [Params, { authenticator: { type: 'ApiKeyAuthenticator', api_token: 'token',
      inject_into: { type: 'RequestOption', inject_into: 'request_parameter', field_name: 'key' } } }, /parameters conflict with authentication/u],
    [HeadersRequest, { request_headers: { authorization: 'configured' } }, /headers conflict/u],
    [HeadersRequest, { authenticator: { type: 'BearerAuthenticator', api_token: 'token' } }, /headers conflict with authentication/u],
    [Json, { request_body_json: { value: 2 } }, /JSON body conflicts/u],
    [Form, { request_body_data: { value: 2 } }, /form body conflicts/u],
  ]) {
    const reader = source(async () => assert.fail('Conflicting requests must not be sent'), {
      creation_requester: { type: 'CustomRequester', class_name: 'Request', ...extra },
    }, { customRequesterClasses: new Map([['Request', Custom]]) });
    await assert.rejects(read(reader), error);
  }
});

async function waitForAsyncStep(predicate) {
  for (let i = 0; i < 200; i++) {
    await setImmediate();
    if (predicate()) return;
  }
  assert.fail('Async job did not reach the expected step');
}

test('aborts and deletes jobs whose polling deadline expires', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: Date.now() });
  const calls = [];
  const reader = source(async (url) => {
    const path = new URL(url).pathname;
    calls.push(path);
    return Response.json({ id: 'job' });
  }, { polling_job_timeout: 1 });
  const observed = read(reader).then((value) => ({ value }), (error) => ({ error }));
  for (let i = 0; calls.length < 9 && i < 200; i++) {
    await setImmediate();
    t.mock.timers.tick(60_000);
  }
  const outcome = await observed;
  assert.match(outcome.error?.message ?? '', /failed after 3 attempts/u);
  assert.deepEqual(calls, Array.from({ length: 3 }, () => ['/create', '/abort', '/delete']).flat());
});

test('waits for the configured delay before retrying a failed job', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: Date.now() });
  const calls = [];
  let attempt = 0;
  const reader = source(async (url) => {
    const path = new URL(url).pathname;
    calls.push(path);
    if (path === '/create') return Response.json({ id: 'job' + ++attempt });
    if (path.startsWith('/poll/')) return Response.json({ status: attempt === 1 ? 'failed' : 'done', targets: ['a'] });
    if (path.startsWith('/download/')) return Response.json({ rows: [{ id: 'a' }] });
    return Response.json({});
  }, { failed_retry_wait_time_in_seconds: 2 });
  const observed = read(reader).then((value) => ({ value }), (error) => ({ error }));
  await waitForAsyncStep(() => calls.includes('/create'));
  t.mock.timers.tick(5_000);
  await waitForAsyncStep(() => calls.includes('/delete'));
  await setImmediate();
  t.mock.timers.tick(1_999);
  await setImmediate();
  assert.deepEqual(calls, ['/create', '/poll/job1', '/delete']);
  t.mock.timers.tick(1);
  await waitForAsyncStep(() => attempt === 2);
  t.mock.timers.tick(5_000);
  const outcome = await observed;
  if ('error' in outcome) throw outcome.error;
  assert.deepEqual(outcome.value, [{ id: 'a' }]);
  assert.deepEqual(calls, ['/create', '/poll/job1', '/delete', '/create', '/poll/job2', '/download/a', '/delete']);
});
