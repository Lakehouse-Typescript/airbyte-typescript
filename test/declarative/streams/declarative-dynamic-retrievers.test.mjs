import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

const spec = { type: 'Spec', connection_specification: { type: 'object' } };
const selector = { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } };
const retriever = () => ({ type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
  record_selector: structuredClone(selector) });
const stream = () => ({ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' }, retriever: retriever() });
const custom = { type: 'CustomRetriever', class_name: 'Fixture' };
function source(definition, Fixture, fetcher = async () => Response.json({ rows: [{ id: 1 }] })) {
  return new DeclarativeManifestSource({ spec, check: { type: 'CheckStream', stream_names: ['items'] }, ...definition },
    { customRetrieverClasses: new Map([['Fixture', Fixture]]), client: new HttpClient({ maxRetries: 0, fetcher }) });
}
async function read(reader) {
  const catalog = await reader.discover({});
  const records = [];
  for await (const message of await reader.read({}, { streams: catalog.streams.map((stream) => ({
    stream, sync_mode: 'full_refresh', destination_sync_mode: 'append',
  })) })) if (message.type === 'RECORD') records.push([message.record.stream, message.record.data]);
  return records;
}

test('builds a schema from custom retriever fields and maps types', async () => {
  const calls = [];
  class Fields {
    constructor(context) { calls.push(context.streamName); }
    async *readRecords() {
      yield { fields: [{ name: 'id', kind: 'number' }, { name: 'tags', kind: { field_type: 'array', items: 'string' } }] };
    }
  }
  const definition = { ...stream(), schema_loader: { type: 'DynamicSchemaLoader', retriever: custom,
    schema_type_identifier: { type: 'SchemaTypeIdentifier', key_pointer: ['name'], schema_pointer: ['fields'],
      type_pointer: ['kind'], types_mapping: [{ current_type: 'number', target_type: 'integer',
        condition: '{{ raw_schema.name == "id" }}' }] }, additional_properties: false } };
  const reader = source({ streams: [definition] }, Fields);
  const schema = (await reader.discover({})).streams[0].json_schema;
  assert.deepEqual(schema.properties, { id: { type: ['null', 'integer'] },
    tags: { type: ['null', 'array'], items: { type: ['null', 'string'] } } });
  assert.equal(schema.additionalProperties, false);
  assert.ok(calls.every((name) => name === 'items'));
  assert.deepEqual(await read(reader), [['items', { id: 1 }]]);
  await assert.rejects(source({ streams: [definition] }, class {}).discover({}), /must implement readRecords/u);
});

test('resolves dynamic stream components with a custom retriever', async () => {
  class Components {
    async *readRecords() { yield { name: 'items' }; yield { name: 'orders' }; }
  }
  const paths = [];
  const reader = source({ streams: [], dynamic_streams: [{ type: 'DynamicDeclarativeStream', stream_template: stream(),
    components_resolver: { type: 'HttpComponentsResolver', retriever: custom, components_mapping: [
      { type: 'ComponentMappingDefinition', field_path: ['name'], value: '{{ components_values.name }}' },
      { type: 'ComponentMappingDefinition', field_path: ['retriever', 'requester', 'url'],
        value: 'https://example.com/{{ components_values.name }}' },
    ] } }] }, Components, async (input) => {
    const name = new URL(input).pathname.slice(1);
    paths.push(name);
    return Response.json({ rows: [{ name }] });
  });
  assert.deepEqual(await read(reader), [['items', { name: 'items' }], ['orders', { name: 'orders' }]]);
  assert.deepEqual(paths, ['items', 'orders']);
});

test('uses a custom retriever for truncated child lists and falls back to embedded items', async () => {
  const parents = [];
  class Children {
    constructor({ parameters }) { assert.equal(parameters.kind, 'child'); }
    async *readRecords({ streamSlice }) {
      parents.push(streamSlice.parent_record.id);
      if (streamSlice.parent_record.id === 'a') yield { id: 'fetched' };
    }
  }
  const definition = stream();
  definition.retriever.record_selector.extractor.record_expander = { type: 'RecordExpander',
    expand_records_from_field: ['children', 'data'], truncation_indicator_path: ['children', 'has_more'],
    truncated_list_retriever: { ...custom, parameters: { kind: 'child' } }, remain_original_record: true };
  const reader = source({ streams: [definition] }, Children, async () => Response.json({ rows: [
    { id: 'a', children: { has_more: true, data: [{ id: 'embedded-a' }] } },
    { id: 'b', children: { has_more: true, data: [{ id: 'embedded-b' }] } },
  ] }));
  const records = await read(reader);
  assert.deepEqual(parents, ['a', 'b']);
  assert.deepEqual(records.map(([, record]) => [record.id, record.original_record.id]),
    [['fetched', 'a'], ['embedded-b', 'b']]);
});
