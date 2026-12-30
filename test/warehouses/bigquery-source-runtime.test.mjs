import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import test from 'node:test';
import { BigQuery } from '@google-cloud/bigquery';
import { BigQuerySource } from '../../dist/connectors/bigquery.js';

const fields = [
  { name: 'id', type: 'INTEGER', mode: 'REQUIRED' },
  { name: 'updated', type: 'TIMESTAMP' },
  { name: 'document', type: 'JSON' },
  { name: 'periods', type: 'RANGE', mode: 'REPEATED', rangeElementType: { type: 'DATE' } },
  { name: 'details', type: 'RECORD', fields: [{ name: 'enabled', type: 'BOOLEAN' },
    { name: 'bytes', type: 'BYTES' }] },
];
const config = { project_id: 'source-project', job_project_id: 'billing-project', dataset_id: 'dataset',
  cursor_fields: { 'dataset.items': 'updated' }, fetch_size: 2 };
class BigQueryInt { constructor(value) { this.value = value; } }
class BigQueryTimestamp { constructor(value) { this.value = value; } }
function setup(t, rows = []) {
  const queries = [], streamOptions = [];
  const table = { id: 'items', getMetadata: async () => [{ type: 'TABLE', schema: { fields },
    tableConstraints: { primaryKey: { columns: ['id', 'missing'] } } }] };
  const dataset = { id: 'dataset', getMetadata: async () => [{ location: 'EU' }],
    getTables: async () => [[table]], table: () => table };
  t.mock.method(BigQuery.prototype, 'dataset', () => dataset);
  t.mock.method(BigQuery.prototype, 'getDatasets', async () => [[dataset]]);
  t.mock.method(BigQuery.prototype, 'createQueryJob', async (query) => {
    queries.push(query);
    return [{ getQueryResultsStream: (options) => { streamOptions.push(options); return Readable.from(rows); },
      getQueryResults: async () => [[{ connected: 1 }]] }];
  });
  return { queries, streamOptions, dataset, table };
}
async function collect(source, configuration, catalog, state = []) {
  const messages = [];
  for await (const message of source.read(configuration, catalog, state)) messages.push(message);
  return messages;
}

test('BigQuery discovers typed fields, keys, ranges and cursor configuration', async (t) => {
  setup(t);
  const source = new BigQuerySource();
  assert.equal((await source.check(config)).status, 'SUCCEEDED');
  const [stream] = (await source.discover(config)).streams;
  assert.equal(stream.namespace, 'dataset');
  assert.deepEqual(stream.source_defined_primary_key, [['id']]);
  assert.deepEqual(stream.default_cursor_field, ['updated']);
  assert.equal(stream.json_schema.properties.periods.items['x-bigquery-range-element-type'], 'DATE');
  assert.equal(stream.json_schema.properties.document['x-bigquery-json-envelope'], true);
  assert.equal(stream.json_schema.properties.details.properties.bytes.contentEncoding, 'base64');
  assert.equal((await source.discover({ project_id: 'source-project', table_names: ['dataset.items'] })).streams.length, 1);
  for (const invalid of [{ table_names: ['missing'] }, { table_names: ['items', 'items'] },
    { cursor_fields: { items: 'details' } }, { cursor_fields: { items: 'missing' } },
    { cursor_fields: { missing: 'id' } }, { cursor_fields: [] }]) {
    await assert.rejects(source.discover({ ...config, ...invalid }));
  }
});

test('BigQuery reads typed rows with parameterized incremental cursors and checkpoints', async (t) => {
  const { queries, streamOptions } = setup(t, [
    { id: new BigQueryInt('42'), updated: new BigQueryTimestamp('2025-01-02T00:00:00Z'),
      document: '{"x":[1,null]}', periods: [{ start: '2025-01-01', end: null }],
      details: { enabled: true, bytes: Buffer.from('hello') } },
    { id: new BigQueryInt('9007199254740993'), updated: new BigQueryTimestamp('2025-01-03T00:00:00Z'),
      document: 'null', periods: [], details: null },
  ]);
  const source = new BigQuerySource();
  const [stream] = (await source.discover(config)).streams;
  const state = [{ type: 'STREAM', stream: { stream_descriptor: { name: 'items', namespace: 'dataset' },
    stream_state: { updated: '2025-01-01T00:00:00Z' } } }];
  const messages = await collect(source, config, { streams: [{ stream, sync_mode: 'incremental',
    destination_sync_mode: 'append' }] }, state);
  const records = messages.filter((message) => message.type === 'RECORD');
  assert.deepEqual(records[0].record.data, { id: 42, updated: '2025-01-02T00:00:00Z', document: { value: { x: [1, null] } },
    periods: [{ start: '2025-01-01', end: null }], details: { enabled: true, bytes: 'aGVsbG8=' } });
  assert.equal(records[1].record.data.id, '9007199254740993');
  assert.deepEqual(records[1].record.data.document, { value: null });
  assert.equal(messages.at(-1).state.stream.stream_state.updated, '2025-01-03T00:00:00Z');
  assert.match(queries[0].query, /RANGE_START\(_airbyte_source\.`periods`|RANGE_START\(_airbyte_element_/u);
  assert.match(queries[0].query, /WHERE \(_airbyte_source\.`updated` >= CAST\(@airbyte_cursor AS TIMESTAMP\)/u);
  assert.deepEqual(queries[0].params, { airbyte_cursor: '2025-01-01T00:00:00Z' });
  assert.equal(queries[0].location, 'EU');
  assert.deepEqual(streamOptions, [{ maxResults: 2, wrapIntegers: true, parseJSON: false }]);
});

test('BigQuery rejects schema drift, lossy JSON, invalid cursors and credentials', async (t) => {
  const raw = [{ id: 1, updated: '2025-01-01', document: '{"n":9007199254740993}', periods: [], details: null }];
  const { table } = setup(t, raw);
  const source = new BigQuerySource();
  const [stream] = (await source.discover(config)).streams;
  const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
  await assert.rejects(collect(source, config, catalog), /cannot be represented exactly/u);
  raw[0] = { id: 1, updated: null, document: null, periods: [], details: null };
  await assert.rejects(collect(source, config, catalog), /non-null/u);
  raw[0] = { id: 1, updated: '2025-01-01', document: null, periods: [], details: null, extra: 1 };
  await assert.rejects(collect(source, config, catalog), /schema changed/u);
  await assert.rejects(collect(source, config, { streams: [{ ...catalog.streams[0], cursor_field: ['id'] }] }), /must use cursor/u);
  assert.equal((await source.check({ project_id: 'p', credentials_json: '{' })).status, 'FAILED');
  table.getMetadata = async () => { throw new Error('denied'); };
  await assert.rejects(source.discover(config), /denied/u);
});

test('BigQuery decodes native values and validates nested ranges and repeated fields', async (t) => {
  const raw = [{ id: 9007199254740993n, updated: new Date('2025-01-01T00:00:00Z'), document: '{"value":true}',
    periods: [{ start: '2025-01-01', end: null }], details: { enabled: true, bytes: Buffer.from('a') } }];
  setup(t, raw);
  const source = new BigQuerySource();
  const settings = { project_id: 'project', dataset_id: 'dataset' };
  const [stream] = (await source.discover(settings)).streams;
  const catalog = { streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
  const [message] = await collect(source, settings, catalog);
  assert.deepEqual(message.record.data, { id: '9007199254740993', updated: '2025-01-01T00:00:00.000Z',
    document: { value: { value: true } }, periods: [{ start: '2025-01-01', end: null }],
    details: { enabled: true, bytes: 'YQ==' } });
  const valid = raw[0];
  for (const [change, error] of [
    [{ document: {} }, /must contain JSON text/u], [{ document: '{' }, /could not be decoded/u],
    [{ periods: 'bad' }, /must be an array/u], [{ periods: [1] }, /invalid value/u],
    [{ periods: [{ end: null }] }, /missing start/u], [{ periods: [{ start: 12, end: null }] }, /invalid start/u],
    [{ details: { enabled: true } }, /schema changed/u],
  ]) {
    raw[0] = { ...valid, ...change };
    await assert.rejects(collect(source, settings, catalog), error);
  }
  raw[0] = 'invalid';
  await assert.rejects(collect(source, settings, catalog), /must be an object/u);
});

test('BigQuery rejects non-finite floating cursors before checkpointing', async (t) => {
  const raw = [{ score: NaN }];
  const { table } = setup(t, raw);
  table.getMetadata = async () => [{ type: 'TABLE', schema: { fields: [{ name: 'score', type: 'FLOAT64' }] } }];
  const source = new BigQuerySource();
  const settings = { project_id: 'project', dataset_id: 'dataset', cursor_fields: { items: 'score' } };
  const [stream] = (await source.discover(settings)).streams;
  const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
  for (const score of [NaN, Infinity, '-Infinity', 'NaN']) {
    raw[0] = { score };
    await assert.rejects(collect(source, settings, catalog), /finite values/u);
  }
  const saved = [{ type: 'STREAM', stream: { stream_descriptor: { name: 'items', namespace: 'dataset' },
    stream_state: { score: 'Infinity' } } }];
  await assert.rejects(collect(source, settings, catalog, saved), /finite values/u);
});

test('BigQuery resolves datasets and rejects ambiguous table names', async (t) => {
  const table = (id) => ({ id, getMetadata: async () => [{ schema: { fields: [{ name: 'id', type: 'INT64' }] } }] });
  const datasets = ['first', 'second'].map((id) => ({ id, getTables: async () => [[table('items')]] }));
  t.mock.method(BigQuery.prototype, 'getDatasets', async () => [datasets]);
  const source = new BigQuerySource();
  const settings = { project_id: 'project' };
  assert.equal((await source.check(settings)).status, 'SUCCEEDED');
  assert.equal((await source.discover(settings)).streams.length, 2);
  await assert.rejects(source.discover({ ...settings, table_names: ['items'] }), /ambiguous/u);
  const selected = await source.discover({ ...settings, table_names: ['second.items'], cursor_fields: { 'second.items': 'id' } });
  assert.equal(selected.streams[0].namespace, 'second');
  assert.deepEqual(selected.streams[0].default_cursor_field, ['id']);
  await assert.rejects(source.discover({ ...settings, cursor_fields: { items: 'id' } }), /unavailable/u);
});

test('BigQuery projects ranges inside nested and repeated records', async (t) => {
  const raw = [{ details: {
    label: 'first', active_period: { start: '2025-01-01T00:00:00', end: null },
    history: [{ ranges: [{ start: null, end: '2025-02-01T00:00:00Z' }] }],
  } }];
  const { table, queries } = setup(t, raw);
  const nestedFields = [{ name: 'details', type: 'RECORD', fields: [
    { name: 'label', type: 'STRING' },
    { name: 'active_period', type: 'RANGE', rangeElementType: { type: 'DATETIME' } },
    { name: 'history', type: 'RECORD', mode: 'REPEATED', fields: [
      { name: 'ranges', type: 'RANGE', mode: 'REPEATED', rangeElementType: { type: 'TIMESTAMP' } },
    ] },
  ] }];
  table.getMetadata = async () => [{ type: 'TABLE', schema: { fields: nestedFields } }];
  const source = new BigQuerySource();
  const [stream] = (await source.discover({ project_id: 'project', dataset_id: 'dataset' })).streams;
  const messages = await collect(source, { project_id: 'project', dataset_id: 'dataset' }, {
    streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' }],
  });
  assert.deepEqual(messages.find((message) => message.type === 'RECORD').record.data, raw[0]);
  const query = queries[0].query;
  assert.ok(query.includes('RANGE_START(_airbyte_source.\x60details\x60.\x60active_period\x60)'));
  assert.match(query, /UNNEST\(_airbyte_source\.\x60details\x60\.\x60history\x60\)/u);
  assert.match(query, /RANGE_START\(_airbyte_element_\d+\)/u);
  assert.match(query, /ORDER BY _airbyte_offset_\d+/u);
  nestedFields[0].fields[1].rangeElementType.type = 'TIME';
  await assert.rejects(source.discover({ project_id: 'project', dataset_id: 'dataset' }), /requires a DATE, DATETIME, or TIMESTAMP/u);
});
