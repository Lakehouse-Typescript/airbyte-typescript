import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

const custom = name => ({ type: 'CustomPartitionRouter', class_name: name });
const option = (inject_into, field_name) => ({ type: 'RequestOption', inject_into, field_name });

function router(methods) {
  return class {
    constructor() {
      for (const [name, value] of Object.entries(methods)) this[name] = () => value;
    }
    *streamSlices() { yield { partition: {} }; }
  };
}

function source({ requester = {}, routers = {}, cursor, paginator } = {}, fetcher = async () => Response.json({ rows: [] })) {
  const names = Object.keys(routers);
  const stream = { type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
    ...(cursor ? { incremental_sync: cursor } : {}),
    retriever: { type: 'SimpleRetriever',
      requester: { type: 'HttpRequester', url: 'https://example.com/items', http_method: 'POST', ...requester },
      record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } },
      ...(names.length ? { partition_router: names.map(custom) } : {}), ...(paginator ? { paginator } : {}) } };
  return new DeclarativeManifestSource({ spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] }, streams: [stream] },
  { client: new HttpClient({ maxRetries: 0, fetcher }),
    customPartitionRouterClasses: new Map(Object.entries(routers).map(([name, methods]) => [name, router(methods)])) });
}

async function read(reader, sync_mode = 'full_refresh') {
  const catalog = await reader.discover({});
  const result = [];
  for await (const message of await reader.read({}, { streams: [{ stream: catalog.streams[0],
    sync_mode, destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') result.push(message.record.data);
  }
  return result;
}

test('merges matching nested router JSON and encodes form values', async () => {
  const json = source({ requester: { request_body_json: { filter: { enabled: true, tags: ['a', 'b'] } } },
    routers: { One: { requestBodyJson: { filter: { enabled: true, tags: ['a', 'b'], tenant: 'one' } } },
      Two: { requestBodyJson: { filter: { tenant: 'one', region: 'eu' } } } } }, async (_url, init) => {
    assert.deepEqual(JSON.parse(init.body), { filter: { enabled: true, tags: ['a', 'b'], tenant: 'one', region: 'eu' } });
    return Response.json({ rows: [{ id: 1 }] });
  });
  assert.deepEqual(await read(json), [{ id: 1 }]);
  const form = source({ requester: { request_body_data: { fixed: 'yes' } },
    routers: { One: { requestBodyData: { tag: ['a', 'b'], count: 2 } } } }, async (_url, init) => {
    const body = new URLSearchParams(init.body);
    assert.deepEqual(body.getAll('tag'), ['a', 'b']);
    assert.equal(body.get('count'), '2');
    assert.equal(body.get('fixed'), 'yes');
    return Response.json({ rows: [] });
  });
  await read(form);
});

test('rejects conflicting custom partition request values and body formats', async () => {
  const never = async () => assert.fail('Conflicting requests must not be sent');
  const cases = [
    [{ requester: { request_headers: { 'X-Tenant': 'configured' } },
      routers: { One: { requestHeaders: { 'x-tenant': 'custom' } } } }, /headers conflict with request_headers/u],
    [{ requester: { authenticator: { type: 'BearerAuthenticator', api_token: 'token' } },
      routers: { One: { requestHeaders: { Authorization: 'custom' } } } }, /headers conflict with authentication/u],
    [{ routers: { One: { requestHeaders: { 'X-Tenant': 'one' } }, Two: { requestHeaders: { 'x-tenant': 'two' } } } }, /headers conflict/u],
    [{ requester: { request_parameters: { tenant: 'configured' } },
      routers: { One: { requestParams: { tenant: 'custom' } } } }, /parameters conflict with request_parameters/u],
    [{ requester: { authenticator: { type: 'ApiKeyAuthenticator', api_token: 'token',
      inject_into: option('request_parameter', 'key') } },
      routers: { One: { requestParams: { key: 'custom' } } } }, /parameters conflict with authentication/u],
    [{ routers: { One: { requestParams: { tenant: 'one' } }, Two: { requestParams: { tenant: 'two' } } } }, /parameters conflict/u],
    [{ requester: { request_body_data: { tenant: 'configured' } },
      routers: { One: { requestBodyData: { tenant: 'custom' } } } }, /body data conflicts/u],
    [{ requester: { request_body_json: { filter: { tags: ['a', 'b'] } } },
      routers: { One: { requestBodyJson: { filter: { tags: ['a', 'c'] } } } } }, /body JSON conflicts at filter.tags/u],
    [{ routers: { One: { requestBodyData: {} }, Two: { requestBodyJson: {} } } }, /cannot combine form and JSON/u],
    [{ requester: { request_body_json: {} }, routers: { One: { requestBodyData: {} } } }, /must use the configured body format/u],
    [{ requester: { request_body_data: {} }, routers: { One: { requestBodyJson: {} } } }, /must use the configured body format/u],
  ];
  for (const [definition, error] of cases) await assert.rejects(read(source(definition, never)), error);
});

test('rejects custom partition values that collide with cursor and query properties', async () => {
  const never = async () => assert.fail('Conflicting requests must not be sent');
  for (const [location, method, key, error] of [
    ['header', 'requestHeaders', 'X-Since', /headers conflict with cursor option/u],
    ['request_parameter', 'requestParams', 'since', /parameters conflict with cursor option/u],
  ]) {
    const reader = source({ cursor: { type: 'IncrementingCountCursor', cursor_field: 'id', start_value: 1,
      start_value_option: option(location, key) }, routers: { One: { [method]: { [key]: 'custom' } } } }, never);
    await assert.rejects(read(reader, 'incremental'), error);
  }
  const reader = source({ requester: { request_parameters: { fields: {
    type: 'QueryProperties', property_list: ['id'],
  } } }, routers: { One: { requestParams: { fields: 'custom' } } } }, never);
  await assert.rejects(read(reader), /parameters conflict with QueryProperties/u);
});
