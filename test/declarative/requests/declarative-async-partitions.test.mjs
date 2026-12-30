import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

const selector = { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } };
const requester = (path, extra = {}) => ({ type: 'HttpRequester', url: 'https://example.com/' + path,
  http_method: 'POST', ...extra });
const parent = { type: 'DeclarativeStream', name: 'parents', json_schema: { type: 'object' },
  retriever: { type: 'SimpleRetriever', requester: requester('parents'), record_selector: selector } };

function source(router, creation, fetcher, options = {}) {
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' }, retriever: {
      type: 'AsyncRetriever', creation_requester: creation, polling_requester: requester('poll'),
      download_requester: requester('download'), delete_requester: requester('delete'),
      status_extractor: { type: 'DpathExtractor', field_path: ['status'] },
      status_mapping: { running: ['running'], completed: ['done'], failed: ['failed'], timeout: ['timeout'] },
      record_selector: selector, partition_router: router,
    } }],
  }, { client: new HttpClient({ maxRetries: 0, fetcher }), ...options });
}

function parentRouter(injectInto) {
  return { type: 'SubstreamPartitionRouter', parent_stream_configs: [{ type: 'ParentStreamConfig', stream: parent,
    parent_key: 'id', partition_field: 'tenant', request_option: { type: 'RequestOption', inject_into: injectInto,
      ...(injectInto === 'body_json' ? { field_path: ['filter', 'tenant'] } : { field_name: 'tenant' }) } }] };
}

async function read(reader) {
  const catalog = await reader.discover({});
  const records = [];
  for await (const message of await reader.read({}, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') records.push(message.record.data);
  }
  return records;
}

function accelerate(t) {
  const original = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', (callback, milliseconds, ...args) => original(callback, Math.min(milliseconds, 2), ...args));
}

test('async jobs inject parent values into every request format', async (t) => {
  accelerate(t);
  for (const location of ['header', 'request_parameter', 'body_data', 'body_json']) {
    const calls = [];
    const reader = source(parentRouter(location), requester('create'), async (input, init) => {
      const url = new URL(input);
      if (url.pathname === '/parents') return Response.json({ rows: [{ id: 'one' }] });
      calls.push(url.pathname);
      if (location === 'header') assert.equal(new Headers(init.headers).get('tenant'), 'one');
      if (location === 'request_parameter') assert.equal(url.searchParams.get('tenant'), 'one');
      if (location === 'body_data') assert.equal(new URLSearchParams(init.body).get('tenant'), 'one');
      if (location === 'body_json') assert.deepEqual(JSON.parse(init.body), { filter: { tenant: 'one' } });
      if (url.pathname === '/poll') return Response.json({ status: 'done' });
      if (url.pathname === '/download') return Response.json({ rows: [{ id: 1 }] });
      return Response.json({ id: 'job' });
    });
    assert.deepEqual(await read(reader), [{ id: 1 }], location);
    assert.deepEqual(calls, ['/create', '/poll', '/download', '/delete'], location);
  }
});

test('async custom requests reject partition and authentication collisions', async () => {
  class HeaderRequest {
    getUrl() { return 'https://example.com/create'; }
    getRequestHeaders() { return { Tenant: 'custom' }; }
  }
  class QueryRequest extends HeaderRequest {
    getRequestHeaders() { return {}; }
    getRequestParams() { return { tenant: 'custom' }; }
  }
  const never = async () => assert.fail('Conflicting requests must not be sent');
  for (const [location, Request, error] of [
    ['header', HeaderRequest, /headers conflict with partition option/u],
    ['request_parameter', QueryRequest, /parameters conflict with partition option/u],
  ]) {
    const reader = source({ type: 'ListPartitionRouter', cursor_field: 'tenant', values: ['one'],
      request_option: { type: 'RequestOption', inject_into: location, field_name: 'tenant' } },
    { type: 'CustomRequester', class_name: 'Request' }, never,
    { customRequesterClasses: new Map([['Request', Request]]) });
    await assert.rejects(read(reader), error);
  }
  class AuthHeader extends HeaderRequest {
    getRequestHeaders() { return { Authorization: 'custom' }; }
  }
  const withCollision = source(undefined, { type: 'CustomRequester', class_name: 'Request',
    authenticator: { type: 'BearerAuthenticator', api_token: 'token' } }, never,
  { customRequesterClasses: new Map([['Request', AuthHeader]]) });
  await assert.rejects(read(withCollision), /headers conflict with authentication/u);
});

test('async jobs reject incompatible body injection before sending the request', async (t) => {
  accelerate(t);
  for (const [location, body] of [
    ['body_data', { request_body: { type: 'RequestBodyPlainText', value: 'raw' } }],
    ['body_json', { request_body: { type: 'RequestBodyPlainText', value: 'raw' } }],
    ['body_data', { request_body_json: { fixed: true } }],
    ['body_json', { request_body_data: { fixed: 'yes' } }],
  ]) {
    const reader = source(parentRouter(location), requester('create', body), async (input) => {
      if (new URL(input).pathname === '/parents') return Response.json({ rows: [{ id: 'one' }] });
      assert.fail('Incompatible requests must not be sent');
    });
    await assert.rejects(read(reader), /body.*(format|combined)|RequestBodyPlainText/u);
  }
});
