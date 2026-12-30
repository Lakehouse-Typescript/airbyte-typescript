import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';

function source(fields, identifier = {}, loader = {}) {
  class Fields {
    *readRecords() { yield { fields }; }
  }
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items',
      schema_loader: { type: 'DynamicSchemaLoader',
        retriever: { type: 'CustomRetriever', class_name: 'Fields' },
        schema_type_identifier: { type: 'SchemaTypeIdentifier', key_pointer: ['name'],
          schema_pointer: ['fields'], type_pointer: ['kind'], ...identifier }, ...loader },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: [] } } },
    }],
  }, { customRetrieverClasses: new Map([['Fields', Fields]]) });
}

async function schema(fields, identifier, loader) {
  return (await source(fields, identifier, loader).discover({})).streams[0].json_schema;
}

test('builds nullable unions and nested dynamic field types', async () => {
  const result = await schema([
    { name: 'status', kind: ['string', 'integer'] },
    { name: 'matrix', kind: { type: 'ComplexFieldType', field_type: 'array',
      items: { field_type: 'array', items: 'boolean' } } },
    { name: 'created', kind: 'timestamp_without_timezone' },
    { name: 'updated', kind: 'timestamp_with_timezone' },
    { name: 'local_time', kind: 'time_without_timezone' },
    { name: 'offset_time', kind: 'time_with_timezone' },
    { name: 'day', kind: 'date' },
    { name: 'details', kind: 'object' },
    { name: 'default' },
  ]);
  assert.deepEqual(result.properties, {
    status: { oneOf: [{ type: ['null', 'string'] }, { type: ['null', 'integer'] }] },
    matrix: { type: ['null', 'array'], items: { type: ['null', 'array'], items: { type: ['null', 'boolean'] } } },
    created: { type: ['null', 'string'], format: 'date-time', airbyte_type: 'timestamp_without_timezone' },
    updated: { type: ['null', 'string'], format: 'date-time' },
    local_time: { type: ['null', 'string'], format: 'time', airbyte_type: 'time_without_timezone' },
    offset_time: { type: ['null', 'string'], format: 'time' },
    day: { type: ['null', 'string'], format: 'date' },
    details: { type: ['null', 'object'] },
    default: { type: ['null', 'string'] },
  });
});

test('reports invalid dynamic field definitions before returning a catalog', async () => {
  for (const [fields, identifier, loader, error] of [
    [[{ name: 1, kind: 'string' }], {}, {}, /property key must be a string/u],
    [[{ name: 'x', kind: ['string'] }], {}, {}, /type arrays must contain two strings/u],
    [[{ name: 'x', kind: ['string', 1] }], {}, {}, /type arrays must contain two strings/u],
    [[{ name: 'x', kind: 'unknown' }], {}, {}, /invalid Airbyte data type/u],
    [[{ name: 'x', kind: { field_type: 'object', items: 'string' } }], {}, {}, /items can only be used with an array/u],
    [[{ name: 'x', kind: 7 }], {}, {}, /invalid data type/u],
    [[], { types_mapping: {} }, {}, /types_mapping must be an array/u],
    [[{ name: 'x', kind: 'number' }], { types_mapping: [{ current_type: 'number' }] }, {}, /requires current_type and target_type/u],
    [[{ name: 'x', kind: 'number' }], { types_mapping: [{ current_type: 'number', target_type: 'integer', condition: 1 }] }, {}, /condition must be a string/u],
    [[], {}, { additional_properties: 'yes' }, /additional_properties must resolve to a boolean/u],
  ]) await assert.rejects(schema(fields, identifier, loader), error);
});

test('applies the first matching mapping and preserves unmatched types', async () => {
  const result = await schema([{ name: 'count', kind: 'number' }, { name: 'price', kind: 'number' },
    { name: 'labels', kind: ['string', 'integer'] }], { types_mapping: [
    { current_type: 'number', target_type: 'integer', condition: '{{ raw_schema.name == "count" }}' },
    { current_type: 'number', target_type: 'number' },
    { current_type: ['string', 'integer'], target_type: 'string' },
  ] });
  assert.deepEqual(result.properties, { count: { type: ['null', 'integer'] },
    price: { type: ['null', 'number'] }, labels: { type: ['null', 'string'] } });
});
