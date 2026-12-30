import assert from 'node:assert/strict';
import test from 'node:test';
import { BigQuery } from '@google-cloud/bigquery';
import { BigQueryDestination } from '../../dist/connectors/bigquery.js';

const config = { project_id: 'project', dataset_id: 'dataset', dataset_location: 'US', loading_method: 'batched_inserts', write_batch_size: 2 };
const schema = { type: 'object', properties: {
  id: { type: 'integer' }, value: { type: 'string' }, other: { type: 'string' },
  _ab_cdc_deleted_at: { type: ['null', 'string'] }, _ab_cdc_truncate: { type: 'boolean' },
} };
const catalog = { streams: [{ stream: { name: 'items', json_schema: schema }, sync_mode: 'incremental',
  destination_sync_mode: 'append_dedup', primary_key: [['id']] }] };
const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { cursor: 3 } } };

function setup(t) {
  const events = [];
  const fields = [{ name: 'id', type: 'INT64' }, { name: 'value', type: 'STRING' }, { name: 'other', type: 'STRING' },
    { name: '_ab_cdc_deleted_at', type: 'STRING' }, { name: '_ab_cdc_truncate', type: 'BOOL' }];
  const target = { exists: async () => [true], getMetadata: async () => [{ schema: { fields } }] };
  let count = 0;
  const dataset = { exists: async () => [true], table: () => target, createTable: async () => {
    const id = `temporary_${++count}`;
    return [{ id, insert: async (rows) => { events.push(['insert', id, structuredClone(rows)]); },
      delete: async () => { events.push(['delete-table', id]); } }];
  } };
  target.dataset = dataset;
  t.mock.method(BigQuery.prototype, 'dataset', () => dataset);
  t.mock.method(BigQuery.prototype, 'createQueryJob', async ({ query }) => {
    events.push(['query', query]);
    return [{ getQueryResults: async () => [[]], cancel: async () => {} }];
  });
  return events;
}

async function* input(...data) {
  for (const row of data) yield { type: 'RECORD', record: { stream: 'items', data: row, emitted_at: 1 } };
  yield { type: 'STATE', state };
}

test('BigQuery applies full, partial, deleted and truncated CDC changes in order', async (t) => {
  const events = setup(t);
  const states = [];
  const messages = input({ id: 1, value: 'one', other: 'old' }, { id: 2, value: 'two', other: 'old' },
    { id: 1, value: 'updated' }, { id: 2, _ab_cdc_deleted_at: '2025-01-01T00:00:00Z' },
    { _ab_cdc_truncate: true }, { id: 3, value: 'new', other: 'new' });
  for await (const value of new BigQueryDestination().write(config, catalog, messages, () => events.push(['ack']))) states.push(value);
  assert.deepEqual(states, [state]);
  const queries = events.filter(([kind]) => kind === 'query').map(([, query]) => query);
  assert.match(queries[0], /^MERGE /u);
  assert.match(queries[0], /T\.`value` = S\.`value`/u);
  assert.match(queries[1], /^BEGIN TRANSACTION; SELECT IF\(COUNT\(\*\) = 0/u);
  assert.match(queries[1], /T\.`value` = S\.`value`/u);
  assert.doesNotMatch(queries[1], /T\.`other` = S\.`other`/u);
  assert.match(queries[2], /^MERGE .* WHEN MATCHED THEN DELETE$/u);
  assert.match(queries[3], /^TRUNCATE TABLE `project\.dataset\.items`$/u);
  assert.match(queries[4], /^MERGE /u);
  assert.equal(events.at(-1)[0], 'ack');
  assert.equal(events.filter(([kind]) => kind === 'delete-table').length, 4);
  const inserts = events.filter(([kind]) => kind === 'insert').flatMap(([, , data]) => data);
  assert.deepEqual(inserts.map((row) => row._airbyte_sequence), [0, 1, 2, 3, 4]);
  assert.equal(inserts[0]._ab_cdc_deleted_at, null);
});

test('BigQuery rejects invalid keys before acknowledging CDC changes', async (t) => {
  const events = setup(t);
  let acknowledged = false;
  const output = new BigQueryDestination().write(config, catalog, input({ id: null, value: 'bad' }), () => { acknowledged = true; });
  await assert.rejects(async () => { for await (const _ of output) {} }, /primary key id/u);
  assert.equal(acknowledged, false);
  assert.deepEqual(events, []);
});
