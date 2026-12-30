import assert from 'node:assert/strict';
import test from 'node:test';
import { BigQuery } from '@google-cloud/bigquery';
import { BigQueryDestination } from '../../dist/connectors/bigquery.js';

const config = { project_id: 'project', dataset_id: 'dataset', dataset_location: 'US', loading_method: 'batched_inserts' };

function catalog(schema) {
  return { streams: [{ stream: { name: 'items', json_schema: schema }, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
}

async function* records(data) {
  if (data !== undefined) yield { type: 'RECORD', record: { stream: 'items', data, emitted_at: 1 } };
}

async function write(schema, data) {
  for await (const _ of new BigQueryDestination().write(config, catalog(schema), records(data))) {}
}

function existingTable(t, fields) {
  const patches = [], inserts = [];
  const table = { exists: async () => [true], getMetadata: async () => [{ schema: { fields } }],
    setMetadata: async (patch) => { patches.push(structuredClone(patch)); },
    insert: async (rows) => { inserts.push(structuredClone(rows)); } };
  const dataset = { exists: async () => [true], table: () => table };
  table.dataset = dataset;
  t.mock.method(BigQuery.prototype, 'dataset', () => dataset);
  return { patches, inserts };
}

test('adds nested BigQuery fields while preserving existing field metadata', async (t) => {
  const existing = [
    { name: 'id', type: 'INTEGER', mode: 'NULLABLE', description: 'Identifier' },
    { name: 'payload', type: 'RECORD', mode: 'NULLABLE', fields: [
      { name: 'label', type: 'STRING', mode: 'NULLABLE', maxLength: '100', policyTags: { names: ['tag'] } },
      { name: 'detail', type: 'RECORD', mode: 'NULLABLE', fields: [{ name: 'active', type: 'BOOLEAN' }] },
    ] },
    { name: 'events', type: 'RECORD', mode: 'REPEATED', fields: [{ name: 'number', type: 'FLOAT' }] },
  ];
  const { patches, inserts } = existingTable(t, existing);
  const schema = { type: 'object', properties: {
    id: { type: 'integer' }, payload: { type: 'object', properties: {
      label: { type: 'string' }, detail: { type: 'object', properties: { active: { type: 'boolean' }, code: { type: 'integer' } } },
      count: { type: 'integer' },
    } }, events: { type: 'array', items: { type: 'object', properties: { number: { type: 'number' }, label: { type: 'string' } } } },
    fresh: { type: 'boolean' },
  } };
  const data = { id: 1, payload: { label: 'x', detail: { active: true, code: 2 }, count: 3 },
    events: [{ number: 1.5, label: 'event' }], fresh: true };
  await write(schema, data);
  assert.equal(patches.length, 1);
  const fields = patches[0].schema.fields;
  assert.deepEqual(fields.map((field) => field.name), ['id', 'payload', 'events', 'fresh']);
  assert.deepEqual(fields[0], existing[0]);
  assert.deepEqual(fields[1].fields[0], existing[1].fields[0]);
  assert.deepEqual(fields[1].fields.map((field) => field.name), ['label', 'detail', 'count']);
  assert.deepEqual(fields[1].fields[1].fields.map((field) => field.name), ['active', 'code']);
  assert.deepEqual(fields[2].fields.map((field) => field.name), ['number', 'label']);
  assert.deepEqual(inserts, [[data]]);
});

test('rejects incompatible nested BigQuery types before patching or inserting', async (t) => {
  const { patches, inserts } = existingTable(t, [{ name: 'payload', type: 'RECORD', fields: [
    { name: 'id', type: 'INTEGER' },
  ] }]);
  const schema = { type: 'object', properties: { fresh: { type: 'boolean' }, payload: { type: 'object',
    properties: { id: { type: 'string' } } } } };
  await assert.rejects(write(schema, { fresh: true, payload: { id: '1' } }), /payload\.id.*type/i);
  assert.deepEqual(patches, []);
  assert.deepEqual(inserts, []);
});

test('rejects incompatible BigQuery modes', async (t) => {
  const { patches, inserts } = existingTable(t, [{ name: 'values', type: 'STRING', mode: 'NULLABLE' }]);
  const schema = { type: 'object', properties: { values: { type: 'array', items: { type: 'string' } } } };
  await assert.rejects(write(schema, { values: ['x'] }), /values.*mode/i);
  assert.deepEqual(patches, []);
  assert.deepEqual(inserts, []);
});

test('rejects incompatible BigQuery range element types', async (t) => {
  const { patches, inserts } = existingTable(t, [{ name: 'period', type: 'RANGE', rangeElementType: { type: 'DATETIME' } }]);
  const schema = { type: 'object', properties: { period: { type: 'object',
    'x-bigquery-type': 'RANGE', 'x-bigquery-range-element-type': 'DATE' } } };
  await assert.rejects(write(schema, { period: { start: '2025-01-01', end: '2025-02-01' } }), /period.*range/i);
  assert.deepEqual(patches, []);
  assert.deepEqual(inserts, []);
});

test('re-reads the schema after a concurrent BigQuery patch', async (t) => {
  const patches = [], inserts = [];
  let reads = 0;
  const table = { exists: async () => [true], getMetadata: async () => {
    reads += 1;
    return [{ etag: `version-${reads}`, schema: { fields: [
      { name: 'id', type: 'INTEGER' }, ...(reads > 1 ? [{ name: 'concurrent', type: 'STRING' }] : []),
    ] } }];
  }, setMetadata: async (patch) => {
    patches.push(structuredClone(patch));
    if (patches.length === 1) throw Object.assign(new Error('precondition failed'), { code: 412 });
  }, insert: async (rows) => { inserts.push(rows); } };
  const dataset = { exists: async () => [true], table: () => table };
  table.dataset = dataset;
  t.mock.method(BigQuery.prototype, 'dataset', () => dataset);
  await write({ type: 'object', properties: { id: { type: 'integer' }, added: { type: 'string' } } }, { id: 1, added: 'x' });
  assert.deepEqual(patches.map((patch) => patch.etag), ['version-1', 'version-2']);
  assert.deepEqual(patches[1].schema.fields.map((field) => field.name), ['id', 'concurrent', 'added']);
  assert.equal(inserts.length, 1);
});

test('publishes replacement records by field name when the target has a different layout', async (t) => {
  const queries = [];
  const planned = [
    { name: 'payload', type: 'RECORD', mode: 'NULLABLE', fields: [
      { name: 'first', type: 'STRING' }, { name: 'second', type: 'STRING' },
    ] },
    { name: 'events', type: 'RECORD', mode: 'REPEATED', fields: [
      { name: 'first', type: 'STRING' }, { name: 'second', type: 'STRING' },
    ] },
  ];
  const targetFields = planned.map((field) => ({ ...field, fields: [
    { name: 'second', type: 'STRING' }, { name: 'first', type: 'STRING' }, { name: 'existing', type: 'INTEGER' },
  ] }));
  const target = { exists: async () => [true], getMetadata: async () => [{ schema: { fields: targetFields } }] };
  const replacement = { id: 'replacement', exists: async () => [true],
    getMetadata: async () => [{ schema: { fields: planned } }], insert: async () => {}, delete: async () => {} };
  const dataset = { exists: async () => [true], table: () => target, createTable: async () => [replacement] };
  target.dataset = replacement.dataset = dataset;
  t.mock.method(BigQuery.prototype, 'dataset', () => dataset);
  t.mock.method(BigQuery.prototype, 'createQueryJob', async ({ query }) => {
    queries.push(query);
    return [{ getQueryResults: async () => [[]] }];
  });
  const fields = { first: { type: 'string' }, second: { type: 'string' } };
  const schema = { type: 'object', properties: { payload: { type: 'object', properties: fields },
    events: { type: 'array', items: { type: 'object', properties: fields } } } };
  const current = catalog(schema);
  current.streams[0].destination_sync_mode = 'overwrite';
  for await (const _ of new BigQueryDestination().write(config, current,
    records({ payload: { first: 'a', second: 'b' }, events: [{ first: 'c', second: 'd' }] }))) {}
  const query = queries.find((statement) => statement.startsWith('BEGIN TRANSACTION'));
  assert.ok(query);
  assert.match(query, /_airbyte_source\.`payload`\.`second` AS `second`.*_airbyte_source\.`payload`\.`first` AS `first`/);
  assert.match(query, /CAST\(NULL AS INT64\) AS `existing`/);
  assert.match(query, /UNNEST\(_airbyte_source\.`events`\)/);
  assert.match(query, /WITH OFFSET AS _airbyte_offset_\d+/);
});

test('projects nested JSON and reordered records when merging a staged batch', async (t) => {
  const queries = [], inserts = [];
  const targetFields = [{ name: 'id', type: 'INTEGER' }, { name: 'payload', type: 'RECORD', fields: [
    { name: 'second', type: 'STRING' }, { name: 'doc', type: 'JSON' }, { name: 'first', type: 'STRING' },
  ] }];
  const target = { exists: async () => [true], getMetadata: async () => [{ schema: { fields: targetFields } }] };
  const temporary = { id: 'temporary', insert: async (rows) => { inserts.push(rows); }, delete: async () => {} };
  const dataset = { exists: async () => [true], table: () => target, createTable: async () => [temporary] };
  target.dataset = dataset;
  t.mock.method(BigQuery.prototype, 'dataset', () => dataset);
  t.mock.method(BigQuery.prototype, 'createQueryJob', async ({ query }) => {
    queries.push(query);
    return [{ getQueryResults: async () => [[]] }];
  });
  const schema = { type: 'object', properties: { id: { type: 'integer' }, payload: { type: 'object', properties: {
    first: { type: 'string' }, doc: { type: 'object', 'x-bigquery-type': 'JSON' }, second: { type: 'string' },
  } } } };
  const current = catalog(schema);
  Object.assign(current.streams[0], { sync_mode: 'incremental', destination_sync_mode: 'append_dedup', primary_key: [['id']] });
  for await (const _ of new BigQueryDestination().write(config, current,
    records({ id: 1, payload: { first: 'a', doc: { x: 1 }, second: 'b' } }))) {}
  assert.deepEqual(inserts, [[{ id: 1, payload: { first: 'a', doc: '{"x":1}', second: 'b' }, _airbyte_sequence: 0 }]]);
  assert.match(queries[0], /MERGE /);
  assert.match(queries[0], /`second` AS `second`.*PARSE_JSON\(.*`doc`\) AS `doc`.*`first` AS `first`/);
});

test('rejects duplicate planned column names before writing', async (t) => {
  const { patches, inserts } = existingTable(t, [{ name: 'id', type: 'INTEGER' }]);
  await assert.rejects(write({ type: 'object', properties: { id: { type: 'integer' }, ID: { type: 'integer' } } }, { id: 1 }),
    /duplicate column/i);
  assert.deepEqual(patches, []);
  assert.deepEqual(inserts, []);
});

test('rejects recursive and tuple schemas before changing BigQuery tables', async (t) => {
  const { patches, inserts } = existingTable(t, [{ name: 'id', type: 'INTEGER' }]);
  const recursive = { type: 'object', $defs: { node: { type: 'object', properties: {
    label: { type: 'string' }, child: { $ref: '#/$defs/node' },
  } } }, properties: { tree: { $ref: '#/$defs/node' } } };
  await assert.rejects(write(recursive, { tree: { label: 'root' } }), /recursive schema/u);
  const tuple = { type: 'object', properties: { values: {
    type: 'array', items: [{ type: 'string' }, { type: 'integer' }],
  } } };
  await assert.rejects(write(tuple, { values: ['a', 1] }), /single item schema/u);
  const range = { type: 'object', properties: { period: {
    type: 'object', 'x-bigquery-type': 'RANGE', 'x-bigquery-range-element-type': 'TIME',
  } } };
  await assert.rejects(write(range, { period: { start: '12:00:00', end: null } }), /requires a DATE, DATETIME, or TIMESTAMP/u);
  assert.deepEqual(patches, []);
  assert.deepEqual(inserts, []);
});
