import assert from 'node:assert/strict';
import test from 'node:test';
import { BigQuery } from '@google-cloud/bigquery';
import { BigQueryDestination } from '../../dist/connectors/bigquery.js';

const config = { project_id: 'project', dataset_id: 'dataset', dataset_location: 'US',
  loading_method: 'batched_inserts', write_batch_size: 1 };
const document = { type: 'object', 'x-bigquery-type': 'JSON', 'x-bigquery-json-envelope': true,
  properties: { value: {} } };
const schema = { type: 'object', properties: {
  id: { type: 'integer' },
  documents: { type: 'array', items: document },
  payload: { type: 'object', properties: { document, label: { type: 'string' } } },
  events: { type: 'array', items: { type: 'object', properties: { document } } },
} };
const fields = [
  { name: 'id', type: 'INT64' },
  { name: 'documents', type: 'JSON', mode: 'REPEATED' },
  { name: 'payload', type: 'RECORD', fields: [{ name: 'document', type: 'JSON' }, { name: 'label', type: 'STRING' }] },
  { name: 'events', type: 'RECORD', mode: 'REPEATED', fields: [{ name: 'document', type: 'JSON' }] },
];
const catalog = { streams: [{ stream: { name: 'items', json_schema: schema },
  sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };

test('BigQuery transports nested and repeated JSON values without losing envelopes', async (t) => {
  const inserts = [], queries = [], created = [];
  const target = { exists: async () => [true], getMetadata: async () => [{ schema: { fields } }] };
  const temporary = { id: 'temporary', insert: async (rows) => inserts.push(structuredClone(rows)), delete: async () => {} };
  const dataset = { exists: async () => [true], table: () => target,
    createTable: async (_id, options) => { created.push(options); return [temporary]; } };
  target.dataset = dataset;
  t.mock.method(BigQuery.prototype, 'dataset', () => dataset);
  t.mock.method(BigQuery.prototype, 'createQueryJob', async ({ query }) => {
    queries.push(query); return [{ getQueryResults: async () => [[]] }];
  });
  async function* records(rows) {
    for (const data of rows) yield { type: 'RECORD', record: { stream: 'items', data, emitted_at: 1 } };
  }
  async function write(rows) {
    for await (const _ of new BigQueryDestination().write(config, catalog, records(rows))) {}
  }
  await write([
    { id: 1, documents: [{ value: { a: 1 } }, { value: null }],
      payload: { document: { value: 'text' }, label: 'first' }, events: [{ document: { value: [1, 2] } }] },
    { id: 2, documents: [], payload: null, events: [] },
  ]);
  assert.equal(created.length, 1);
  assert.equal(created[0].schema.fields[1].type, 'STRING');
  assert.equal(created[0].schema.fields[2].fields[0].type, 'STRING');
  assert.deepEqual(inserts, [
    [{ id: 1, documents: ['{"a":1}', 'null'], payload: { document: '"text"', label: 'first' },
      events: [{ document: '[1,2]' }] }],
    [{ id: 2, documents: [], payload: null, events: [] }],
  ]);
  assert.match(queries[0], /PARSE_JSON/u);
  assert.match(queries[0], /UNNEST/u);

  for (const [data, expected] of [
    [{ id: 1, documents: 'bad' }, /repeated field documents must be an array/u],
    [{ id: 1, documents: [{}] }, /documents requires a value envelope/u],
    [{ id: 1, payload: 'bad' }, /record field payload must be an object/u],
    [{ id: 1, events: ['bad'] }, /record field events must be an object/u],
  ]) await assert.rejects(write([data]), expected);
});
