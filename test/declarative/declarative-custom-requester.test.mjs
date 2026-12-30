import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../dist/connectors/declarative.js';
import { HttpClient } from '../../dist/connectors/http.js';

const option = (inject_into, field_name) => ({ type: 'RequestOption', inject_into, field_name });
const cursor = (inject_into, field_name) => ({
  type: 'IncrementingCountCursor', cursor_field: 'seq', start_value: 0,
  start_value_option: option(inject_into, field_name),
});
const partition = (inject_into, field_name) => ({
  type: 'ListPartitionRouter', cursor_field: 'tenant', values: ['a', 'b'],
  request_option: option(inject_into, field_name),
});

function source(Requester, { requester = {}, stream = {}, retriever = {} } = {}, fetcher = async () => Response.json({ rows: [] })) {
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' }, ...stream,
      retriever: { type: 'SimpleRetriever', requester: { type: 'CustomRequester', class_name: 'Request', ...requester },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } },
        ...retriever } }],
  }, { customRequesterClasses: new Map([['Request', Requester]]), client: new HttpClient({ maxRetries: 0, fetcher }) });
}

async function read(reader, mode = 'full_refresh') {
  const catalog = await reader.discover({ token: 'secret' });
  const records = [];
  for await (const message of await reader.read({ token: 'secret' }, { streams: [{
    stream: catalog.streams[0], sync_mode: mode, destination_sync_mode: 'append',
    ...(mode === 'incremental' ? { cursor_field: ['seq'] } : {}),
  }] })) if (message.type === 'RECORD') records.push(message.record.data);
  return records;
}

class Request {
  getUrl() { return new URL('https://example.com/items?existing=yes'); }
  getMethod() { return 'POST'; }
}

test('custom requesters combine partition, cursor and authentication values', async () => {
  let urls = 0;
  class Json extends Request {
    getUrl() { urls++; return super.getUrl(); }
    getRequestParams({ streamPartition }) { return { tags: ['one', streamPartition.tenant] }; }
    getRequestHeaders() { return { 'X-Custom': 'yes' }; }
    getRequestBodyJson() { return { filter: { enabled: true } }; }
  }
  const calls = [];
  const reader = source(Json, {
    requester: { authenticator: { type: 'BearerAuthenticator', api_token: '{{ config.token }}' } },
    stream: { incremental_sync: cursor('body_json', 'since') },
    retriever: { partition_router: partition('request_parameter', 'tenant') },
  }, async (url, init) => {
    const query = new URL(url).searchParams;
    const headers = new Headers(init.headers);
    assert.equal(init.method, 'POST');
    assert.equal(headers.get('authorization'), 'Bearer secret');
    assert.equal(headers.get('x-custom'), 'yes');
    assert.equal(headers.get('content-type'), 'application/json');
    assert.equal(query.get('existing'), 'yes');
    assert.deepEqual(query.getAll('tags'), ['one', query.get('tenant')]);
    assert.deepEqual(JSON.parse(init.body), { filter: { enabled: true }, since: 0 });
    calls.push(query.get('tenant'));
    return Response.json({ rows: [{ seq: calls.length }] });
  });
  assert.deepEqual(await read(reader, 'incremental'), [{ seq: 1 }, { seq: 2 }]);
  assert.deepEqual(calls, ['a', 'b']);
  assert.equal(urls, 2);
});

test('custom requesters combine form bodies with cursor values', async () => {
  class Form extends Request { getRequestBodyData() { return { tag: ['a', 'b'], fixed: 'yes' }; } }
  const reader = source(Form, { stream: { incremental_sync: cursor('body_data', 'since') } }, async (_url, init) => {
    const body = new URLSearchParams(init.body);
    assert.deepEqual(body.getAll('tag'), ['a', 'b']);
    assert.equal(body.get('fixed'), 'yes');
    assert.equal(body.get('since'), '0');
    assert.equal(new Headers(init.headers).get('content-type'), 'application/x-www-form-urlencoded');
    return Response.json({ rows: [] });
  });
  assert.deepEqual(await read(reader, 'incremental'), []);
});

test('custom requesters reject conflicting cursor, partition and pagination fields', async () => {
  class Header extends Request { getRequestHeaders() { return { 'X-Since': 'custom' }; } }
  class Param extends Request { getRequestParams() { return { since: 'custom' }; } }
  const cases = [
    [Header, { stream: { incremental_sync: cursor('header', 'X-Since') } }, 'incremental', /headers conflict with cursor/u],
    [Param, { stream: { incremental_sync: cursor('request_parameter', 'since') } }, 'incremental', /parameters conflict with cursor/u],
    [Header, { retriever: { partition_router: partition('header', 'x-since') } }, 'full_refresh', /headers conflict with partition/u],
    [Param, { retriever: { partition_router: partition('request_parameter', 'since') } }, 'full_refresh', /parameters conflict with partition/u],
    [Header, { retriever: { paginator: { type: 'DefaultPaginator',
      pagination_strategy: { type: 'PageIncrement', page_size: 2 },
      page_size_option: option('header', 'x-since') } } }, 'full_refresh', /headers conflict with pagination/u],
  ];
  for (const [Requester, options, mode, error] of cases) {
    const reader = source(Requester, options, async () => assert.fail('Conflicting requests must not be sent'));
    await assert.rejects(read(reader, mode), error);
  }
});

test('custom requesters validate their implementations and returned values', async () => {
  const cases = [
    [class {}, /must implement getUrl/u],
    [class extends Request { getUrl() { return 3; } }, /getUrl must return/u],
    [class extends Request { getMethod() { return ''; } }, /getMethod must return/u],
    [class extends Request { getRequestParams() { return []; } }, /request parameters/u],
    [class extends Request { getRequestBodyData() { return {}; } getRequestBodyJson() { return {}; } }, /cannot define both/u],
    [class extends Request { getRequestBodyData() { return {}; } }, /body format must match/u, { request_body_json: {} }],
  ];
  for (const [Requester, error, requester] of cases) {
    const reader = source(Requester, { requester }, async () => assert.fail('Invalid requests must not be sent'));
    await assert.rejects(read(reader), error);
  }
});
