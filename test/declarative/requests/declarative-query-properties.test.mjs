import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

const selector = { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } };
const schema = { type: 'object', properties: Object.fromEntries(
  ['id', 'alpha', 'beta', 'gamma', 'delta'].map((key) => [key, { type: 'string' }]),
) };
function source(properties, fetcher) {
  return new DeclarativeManifestSource({ spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] }, streams: [{
      type: 'DeclarativeStream', name: 'items', json_schema: schema, retriever: { type: 'SimpleRetriever',
        requester: { type: 'HttpRequester', url: 'https://example.com/items', request_parameters: { fields: properties } },
        record_selector: selector,
      },
    }],
  }, { client: new HttpClient({ maxRetries: 0, fetcher }) });
}
async function read(reader, fields) {
  const catalog = await reader.discover({});
  const stream = structuredClone(catalog.streams[0]);
  if (fields) stream.json_schema.properties = Object.fromEntries(fields.map((key) => [key, { type: 'string' }]));
  const records = [];
  for await (const message of await reader.read({}, { streams: [{
    stream, sync_mode: 'full_refresh', destination_sync_mode: 'append',
  }] })) if (message.type === 'RECORD') records.push(message.record.data);
  return records;
}

test('query properties discover endpoint fields, select configured fields and merge chunks', async () => {
  const requests = [];
  const properties = { type: 'QueryProperties', property_list: {
    type: 'PropertiesFromEndpoint', property_field_path: ['definition', 'name'],
    retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester',
      url: 'https://example.com/fields', request_parameters: { type: '{{ config.kind | default("contacts") }}' } },
      record_selector: selector },
  }, always_include_properties: ['id'], property_selector: { type: 'JsonSchemaPropertySelector',
    transformations: [{ type: 'RemoveFields', field_pointers: [['gamma']] }] },
  property_chunking: { type: 'PropertyChunking', property_limit_type: 'property_count', property_limit: 1,
    record_merge_strategy: { type: 'GroupByKeyMergeStrategy', key: ['id'] } } };
  const reader = source(properties, async (input) => {
    const url = new URL(input);
    requests.push(url.pathname + '?' + url.searchParams.toString());
    if (url.pathname === '/fields') return Response.json({ rows: ['alpha', 'beta', 'gamma', 'delta'].map(
      (name) => ({ definition: { name } }),
    ) });
    const fields = url.searchParams.get('fields').split(',');
    return Response.json({ rows: [{ id: '1', ...Object.fromEntries(fields.filter((key) => key !== 'id').map((key) => [key, key])) }] });
  });
  assert.deepEqual(await read(reader, ['id', 'alpha', 'gamma', 'delta']), [
    { id: '1', alpha: 'alpha', delta: 'delta' },
  ]);
  assert.equal(requests.filter((path) => path.startsWith('/fields')).length, 1);
  assert.deepEqual(requests.slice(1).map((path) => new URL('https://example.com' + path).searchParams.get('fields')),
    ['id,alpha', 'id,delta']);
});

test('query properties handle unchunked lists, character limits and missing endpoint values', async () => {
  const requests = [];
  const options = { type: 'QueryProperties', property_list: ['alpha', 'beta', 'delta'],
    always_include_properties: ['id'], property_selector: { type: 'JsonSchemaPropertySelector' } };
  const fetcher = async (input) => {
    const fields = new URL(input).searchParams.get('fields');
    requests.push(fields);
    return Response.json({ rows: [{ id: '1' }] });
  };
  assert.deepEqual(await read(source(options, fetcher), ['id', 'beta']), [{ id: '1' }]);
  assert.deepEqual(requests, ['id,beta']);
  requests.length = 0;
  await read(source({ ...options, property_chunking: { type: 'PropertyChunking', property_limit_type: 'characters',
    property_limit: 9 } }, fetcher), ['id', 'alpha', 'beta', 'delta']);
  assert.deepEqual(requests, ['id,alpha', 'id,beta', 'id,delta']);
  const missing = { type: 'QueryProperties', property_list: { type: 'PropertiesFromEndpoint',
    property_field_path: ['name'], retriever: { type: 'SimpleRetriever',
      requester: { type: 'HttpRequester', url: 'https://example.com/fields' }, record_selector: selector } } };
  await assert.rejects(read(source(missing, async () => Response.json({ rows: [{ id: 1 }] }))), /missing name/u);
  await assert.rejects(read(source({ type: 'QueryProperties', property_list: [1] }, fetcher)), /must contain strings/u);
});

test('supports legacy endpoint and stream-level query property definitions', async () => {
  const endpoint = { type: 'PropertiesFromEndpoint', property_field_path: ['name'], retriever: {
    type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/fields' },
    record_selector: selector,
  } };
  for (const definition of [
    { fetch_properties_from_endpoint: endpoint },
    { query_properties: { type: 'QueryProperties', property_list: endpoint } },
  ]) {
    const calls = [];
    const reader = new DeclarativeManifestSource({
      spec: { type: 'Spec', connection_specification: { type: 'object' } },
      check: { type: 'CheckStream', stream_names: ['items'] },
      streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: schema, retriever: {
        type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items',
          request_parameters: { fields: "{{ stream_slice.extra_fields.query_properties }}" }, ...definition },
        record_selector: selector,
      } }],
    }, { client: new HttpClient({ maxRetries: 0, fetcher: async (input) => {
      const url = new URL(input);
      calls.push(url);
      return Response.json({ rows: url.pathname === '/fields' ? [{ name: 'alpha' }, { name: 'beta' }] : [{ id: '1' }] });
    } }) });
    assert.deepEqual(await read(reader), [{ id: '1' }]);
    assert.deepEqual(calls.map((url) => url.pathname), ['/fields', '/items']);
    assert.deepEqual(calls[1].searchParams.getAll('fields'), ['alpha', 'beta']);
  }
});
