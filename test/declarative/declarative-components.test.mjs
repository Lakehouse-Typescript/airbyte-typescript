import assert from 'node:assert/strict';
import { gzipSync } from 'node:zlib';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../dist/connectors/declarative.js';
import { HttpClient } from '../../dist/connectors/http.js';

const schema = { type: 'object', additionalProperties: true };
const selector = { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } };
function stream(overrides = {}) {
  return {
    type: 'DeclarativeStream', name: 'items', json_schema: schema,
    retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
      record_selector: structuredClone(selector) },
    ...overrides,
  };
}
function source(definition, fetcher, options = {}) {
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] }, streams: [definition],
  }, { client: new HttpClient({ maxRetries: 0, fetcher }), ...options });
}
async function read(source, config = {}) {
  const catalog = await source.discover(config);
  const messages = [];
  for await (const message of await source.read(config, { streams: [{
    stream: catalog.streams[0], sync_mode: 'full_refresh', destination_sync_mode: 'append',
  }] })) messages.push(message);
  return messages.filter((message) => message.type === 'RECORD').map(({ record }) => record.data);
}

test('expands nested records and applies parent fields, filters and transformations', async () => {
  const definition = stream({ transformations: [
    { type: 'AddFields', fields: [
      { type: 'AddedFieldDefinition', path: ['count'], value: '{{ record.amount }}', value_type: 'integer' },
      { type: 'AddedFieldDefinition', path: ['source', 'kind'], value: 'api' },
    ] },
    { type: 'RemoveFields', field_pointers: [['amount'], ['source', 'unused']] },
    { type: 'KeysToSnakeCase' },
    { type: 'KeysReplace', old: 'display_', new: 'shown_' },
  ] });
  definition.retriever.record_selector = {
    type: 'RecordSelector',
    extractor: { type: 'DpathExtractor', field_path: ['rows'], record_expander: {
      type: 'RecordExpander', expand_records_from_field: ['children'], merge_parent: true,
      parent_fields: [{ type: 'ParentFieldPath', parent_path: ['id'], record_path: ['parent_id'] }],
      on_no_records: 'emit_parent',
    } },
    record_filter: { type: 'RecordFilter', condition: '{{ record.enabled }}' },
    schema_normalization: 'Default',
  };
  definition.json_schema = { type: 'object', properties: {
    count: { type: 'integer' }, enabled: { type: 'boolean' }, tags: { type: 'array', items: { type: 'string' } },
  } };
  const reader = source(definition, async () => Response.json({ rows: [
    { id: 'p', enabled: true, children: [{ DisplayName: 'One', amount: '12', tags: 'a' }, { DisplayName: 'Two', amount: '4' }] },
    { id: 'q', enabled: false, children: [{ amount: '9' }] },
    { id: 'r', enabled: true, amount: '3', children: [] },
  ] }));
  const records = await read(reader);
  assert.equal(records.length, 3);
  assert.deepEqual(records[0], { id: 'p', enabled: true, shown_name: 'One', tags: ['a'], parent_id: 'p', count: 12, source: { kind: 'api' } });
  assert.equal(records[1].count, 4);
  assert.equal(records[2].id, 'r');
});

test('fetches a truncated child list and retains the parent record', async () => {
  const calls = [];
  const definition = stream();
  definition.retriever.record_selector.extractor.record_expander = {
    type: 'RecordExpander', expand_records_from_field: ['children', 'data'],
    truncation_indicator_path: ['children', 'has_more'], remain_original_record: true,
    truncated_list_retriever: { type: 'SimpleRetriever',
      requester: { type: 'HttpRequester', url: 'https://example.com/children/{{ stream_slice.parent_record.id }}' },
      record_selector: structuredClone(selector) },
  };
  const reader = source(definition, async (url) => {
    const path = new URL(url).pathname;
    calls.push(path);
    return path === '/items' ? Response.json({ rows: [{ id: 'p', children: { has_more: true, total_count: 2, data: [] } }] })
      : Response.json({ rows: [{ id: 'a' }, { id: 'b' }] });
  });
  const records = await read(reader);
  assert.deepEqual(calls, ['/items', '/children/p']);
  assert.deepEqual(records.map(({ id }) => id), ['a', 'b']);
  assert.equal(records[0].original_record.id, 'p');
});

test('combines extraction paths and flattens selected fields', async () => {
  const definition = stream({ transformations: [
    { type: 'DpathFlattenFields', field_path: ['attributes'], delete_origin_value: true,
      key_transformation: { type: 'KeyTransformation', prefix: 'attr_' } },
    { type: 'FlattenFields', flatten_lists: false },
  ] });
  definition.retriever.record_selector.extractor = { type: 'CombinedExtractor', mode: 'union', skip_empty_records: true,
    extractors: [{ type: 'DpathExtractor', field_path: ['first'] }, { type: 'DpathExtractor', field_path: ['second'] }] };
  const reader = source(definition, async () => Response.json({ first: [{ id: 'a', attributes: { label: 'A' } }],
    second: [{ id: 'b', attributes: { label: 'B' } }] }));
  const records = await read(reader);
  assert.deepEqual(records, [{ id: 'a', attr_label: 'A' }, { id: 'b', attr_label: 'B' }]);
  definition.retriever.record_selector.extractor.mode = 'first_match';
  assert.deepEqual((await read(source(definition, async () => Response.json({ first: [], second: [{ id: 'b' }] })))),
    [{ id: 'b' }]);
});

test('groups and unions partition values without duplicate requests', async () => {
  const list = (values) => ({ type: 'ListPartitionRouter', cursor_field: 'id', values });
  const definition = stream();
  definition.retriever.requester.request_parameters = { ids: "{{ stream_partition.id | join(',') }}", region: '{{ stream_partition.region }}' };
  definition.retriever.partition_router = [
    { type: 'GroupingPartitionRouter', group_size: 2, underlying_partition_router: list(['a', 'a', 'b', 'c']) },
    { type: 'ListPartitionRouter', cursor_field: 'region', values: ['eu', 'us'] },
  ];
  const requests = [];
  const records = await read(source(definition, async (url) => {
    const parsed = new URL(url);
    const item = { ids: parsed.searchParams.get('ids'), region: parsed.searchParams.get('region') };
    requests.push(item);
    return Response.json({ rows: [item] });
  }));
  assert.deepEqual(requests, [{ ids: 'a,b', region: 'eu' }, { ids: 'a,b', region: 'us' }, { ids: 'c', region: 'eu' }, { ids: 'c', region: 'us' }]);
  assert.deepEqual(records, requests);
  definition.retriever.partition_router = { type: 'UnionPartitionRouter', partition_field: 'id',
    partition_routers: [list(['a', 'b']), list(['b', 'c'])] };
  definition.retriever.requester.request_parameters = { id: '{{ stream_partition.id }}' };
  assert.deepEqual((await read(source(definition, async (url) => Response.json({ rows: [
    { id: new URL(url).searchParams.get('id') },
  ] })))).map(({ id }) => id), ['a', 'b', 'c']);
});

test('chunks selected query properties and merges records by key', async () => {
  const definition = stream();
  definition.retriever.requester.request_parameters = { properties: {
    type: 'QueryProperties', property_list: ['a', 'b', 'c'], always_include_properties: ['id'],
    property_chunking: { type: 'PropertyChunking', property_limit_type: 'property_count', property_limit: 2,
      record_merge_strategy: { type: 'GroupByKeyMergeStrategy', key: 'id' } },
  } };
  const requests = [];
  const reader = source(definition, async (url) => {
    const fields = new URL(url).searchParams.get('properties').split(',');
    requests.push(fields);
    return Response.json({ rows: [{ id: '1', ...Object.fromEntries(fields.filter((field) => field !== 'id').map((field) => [field, field.toUpperCase()])) }] });
  });
  assert.deepEqual(await read(reader), [{ id: '1', a: 'A', b: 'B', c: 'C' }]);
  assert.deepEqual(requests, [['id', 'a', 'b'], ['id', 'c']]);
});

test('decodes CSV, JSONL and gzip streams and reports malformed inputs', async () => {
  const definition = stream();
  definition.retriever.record_selector.extractor = { type: 'ResponseToFileExtractor' };
  const csv = '\uFEFFid,name,notes\r\n1,"User01, A.","line 1\nline ""2"""\r\n2,User17,\r\n';
  assert.deepEqual(await read(source(definition, async () => new Response(csv, { headers: { 'content-type': 'text/csv; charset=utf-8' } }))),
    [{ id: '1', name: 'User01, A.', notes: 'line 1\nline "2"' }, { id: '2', name: 'User17', notes: null }]);
  definition.retriever.record_selector = { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: [] } };
  definition.retriever.decoder = { type: 'CsvDecoder', delimiter: ';', set_values_to_none: ['NA'] };
  assert.deepEqual(await read(source(definition, async () => new Response('id;name\n1;NA\n2;"A;B"\n'))),
    [{ id: '1', name: null }, { id: '2', name: 'A;B' }]);
  definition.retriever.decoder = { type: 'GzipDecoder', decoder: { type: 'JsonlDecoder' } };
  assert.deepEqual(await read(source(definition, async () => new Response(gzipSync('{"id":1}\n{"id":2}\n')))),
    [{ id: 1 }, { id: 2 }]);
  await assert.rejects(read(source(definition, async () => new Response('not gzip'))), /gzip/u);
  definition.retriever.decoder = { type: 'CsvDecoder', delimiter: ';' };
  await assert.rejects(read(source(definition, async () => new Response('id;name\n1;"open'))), /unclosed quoted field/u);
});
