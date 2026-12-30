import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

const selector = { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } };
const parent = { type: 'DeclarativeStream', name: 'parents', json_schema: { type: 'object' },
  retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/parents' },
    record_selector: selector } };

function source(option, body = {}, parents = [{ id: 'tenant' }]) {
  const calls = [];
  const reader = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', http_method: 'POST',
        url: 'https://example.com/items', ...body }, record_selector: selector,
      partition_router: { type: 'SubstreamPartitionRouter', parent_stream_configs: [{ type: 'ParentStreamConfig',
        stream: parent, parent_key: 'id', partition_field: 'tenant', request_option: option }] } } }],
  }, { client: new HttpClient({ maxRetries: 0, fetcher: async (input, init) => {
    const url = new URL(input);
    if (url.pathname === '/parents') return Response.json({ rows: parents });
    calls.push({ url, headers: new Headers(init.headers), body: init.body });
    return Response.json({ rows: [{ id: 1 }] });
  } }) });
  return { reader, calls };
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

test('injects parent values into query, headers, form and nested JSON bodies', async () => {
  for (const location of ['request_parameter', 'header', 'body_data', 'body_json']) {
    const option = { type: 'RequestOption', inject_into: location,
      ...(location === 'body_json' ? { field_path: ['filter', 'tenant'] } : { field_name: 'tenant' }) };
    const body = location === 'body_data' ? { request_body_data: { fixed: 'yes' } }
      : location === 'body_json' ? { request_body_json: { filter: { fixed: true } } } : {};
    const { reader, calls } = source(option, body);
    assert.deepEqual(await read(reader), [{ id: 1 }]);
    assert.equal(calls.length, 1);
    const call = calls[0];
    if (location === 'request_parameter') assert.equal(call.url.searchParams.get('tenant'), 'tenant');
    if (location === 'header') assert.equal(call.headers.get('tenant'), 'tenant');
    if (location === 'body_data') assert.deepEqual(Object.fromEntries(new URLSearchParams(call.body)), { fixed: 'yes', tenant: 'tenant' });
    if (location === 'body_json') assert.deepEqual(JSON.parse(call.body), { filter: { fixed: true, tenant: 'tenant' } });
  }
});

test('rejects incompatible parent options and non-scalar parent keys', async () => {
  for (const [option, body, expected] of [
    [{ type: 'RequestOption', inject_into: 'body_data', field_name: 'tenant' }, { request_body_json: {} }, /configured body format/u],
    [{ type: 'RequestOption', inject_into: 'body_json', field_path: ['tenant'] }, { request_body_data: {} }, /configured body format/u],
    [{ type: 'RequestOption', inject_into: 'header', field_path: ['tenant'] }, {}, /requires field_name/u],
    [{ type: 'RequestOption', inject_into: 'body_json', field_path: [] }, {}, /must not be empty/u],
  ]) await assert.rejects(read(source(option, body).reader), expected);
  const option = { type: 'RequestOption', inject_into: 'request_parameter', field_name: 'tenant' };
  const { reader, calls } = source(option, {}, [{ id: null }, {}, { id: { nested: true } }]);
  await assert.rejects(read(reader), /parent_key must resolve to a scalar/u);
  assert.deepEqual(calls, []);
});
