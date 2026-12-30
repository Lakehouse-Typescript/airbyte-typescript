import assert from 'node:assert/strict';
import { Writable } from 'node:stream';
import test from 'node:test';
import { BigQuery } from '@google-cloud/bigquery';
import { Storage } from '@google-cloud/storage';
import { BigQueryDestination } from '../../dist/connectors/bigquery.js';

const config = { project_id: 'project', dataset_id: 'dataset', dataset_location: 'EU',
  loading_method: 'gcs_staging', gcs_bucket: 'bucket', gcs_path_prefix: '/sync/data/' };
const schema = { type: 'object', properties: { id: { type: 'integer' }, name: { type: 'string' } } };
const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { id: 2 } } };
function catalog(mode = 'append', jsonSchema = schema) {
  return { streams: [{ stream: { name: 'items', json_schema: jsonSchema }, sync_mode: mode === 'append_dedup' ? 'incremental' : 'full_refresh',
    destination_sync_mode: mode, ...(mode === 'append_dedup' ? { primary_key: [['id']] } : {}) }] };
}
async function* input(...rows) {
  for (const data of rows) yield { type: 'RECORD', record: { stream: 'items', data, emitted_at: 1 } };
  yield { type: 'STATE', state };
}
function setup(t, initialFields = [{ name: 'id', type: 'INT64', mode: 'NULLABLE' }, { name: 'name', type: 'STRING', mode: 'NULLABLE' }]) {
  const events = [], files = new Map(), tables = new Map();
  const dataset = { id: 'dataset', exists: async () => [true], getMetadata: async () => [{}], table: (id) => table(id),
    createTable: async (id, options) => { events.push(['create', id]); const result = table(id, options.schema.fields); return [result]; } };
  function table(id, fields = initialFields) {
    if (tables.has(id)) return tables.get(id);
    const result = { id, dataset, exists: async () => [true], getMetadata: async () => [{ schema: { fields } }],
      setMetadata: async () => {}, delete: async () => { events.push(['delete-table', id]); },
      load: async (uri, options) => { assert.ok(files.has(uri.replace('gs://bucket/', '')));
        events.push(['load', id, uri, options, files.get(uri.replace('gs://bucket/', ''))]); }, insert: async (rows) => { events.push(['insert', id, rows]); } };
    tables.set(id, result);
    return result;
  }
  const bucket = { getMetadata: async () => [{}], file: (name) => ({ name,
    createWriteStream: (options) => {
      assert.equal(options.metadata.contentType, 'application/x-ndjson');
      const chunks = [];
      return new Writable({ write(chunk, _encoding, done) { chunks.push(Buffer.from(chunk)); done(); },
        final(done) { files.set(name, Buffer.concat(chunks).toString()); events.push(['stage', name]); done(); } });
    }, delete: async () => { events.push(['delete-file', name]); files.delete(name); } }) };
  t.mock.method(BigQuery.prototype, 'dataset', () => dataset);
  t.mock.method(Storage.prototype, 'bucket', () => bucket);
  t.mock.method(BigQuery.prototype, 'createQueryJob', async ({ query }) => {
    events.push(['query', query]); return [{ getQueryResults: async () => [[]], cancel: async () => {} }];
  });
  return { events, files, tables };
}
async function write(current, messages, onMessage) {
  const states = [];
  for await (const value of new BigQueryDestination().write(config, current, messages, onMessage)) states.push(value);
  return states;
}

test('BigQuery stages and loads NDJSON before acknowledging a checkpoint', async (t) => {
  const { events, files } = setup(t);
  assert.equal((await new BigQueryDestination().check(config)).status, 'SUCCEEDED');
  const acknowledged = [];
  const states = await write(catalog(), input({ id: 1, name: 'one' }, { id: 2, name: 'two' }), () => {
    events.push(['ack']); acknowledged.push([...files.values()]);
  });
  assert.deepEqual(states, [state]);
  const load = events.find((event) => event[0] === 'load');
  assert.match(load[2], /^gs:\/\/bucket\/sync\/data\/dataset\/items\//u);
  assert.equal(load[3].writeDisposition, 'WRITE_APPEND');
  assert.equal(load[3].location, 'EU');
  assert.deepEqual(load[4].trim().split('\n').map(JSON.parse), [{ id: 1, name: 'one' }, { id: 2, name: 'two' }]);
  assert.deepEqual(acknowledged, [[]]);
  assert.ok(events.findIndex((e) => e[0] === 'load') < events.findIndex((e) => e[0] === 'ack'));
  assert.equal(files.size, 0);
});

test('BigQuery publishes staged overwrites and acknowledges after the transaction', async (t) => {
  const { events, files } = setup(t);
  const states = await write(catalog('overwrite'), input({ id: 1, name: 'one' }), () => events.push(['ack']));
  assert.deepEqual(states, [state]);
  const load = events.find((event) => event[0] === 'load');
  assert.match(load[1], /^_airbyte_replace_/u);
  assert.equal(load[3].writeDisposition, 'WRITE_APPEND');
  const query = events.find((event) => event[0] === 'query')[1];
  assert.match(query, /BEGIN TRANSACTION; TRUNCATE TABLE `project.dataset.items`/u);
  assert.match(query, /COMMIT TRANSACTION/u);
  assert.ok(events.findIndex((e) => e[0] === 'query') < events.findIndex((e) => e[0] === 'ack'));
  assert.ok(events.some((e) => e[0] === 'delete-table' && e[1] === load[1]));
  assert.equal(files.size, 0);
});

test('BigQuery merges staged JSON with ordered deduplication', async (t) => {
  const fields = [{ name: 'id', type: 'INT64', mode: 'NULLABLE' }, { name: 'document', type: 'JSON', mode: 'NULLABLE' }];
  const { events } = setup(t, fields);
  const jsonSchema = { type: 'object', properties: { id: { type: 'integer' }, document: { type: 'object',
    'x-bigquery-type': 'JSON', 'x-bigquery-json-envelope': true, properties: { value: {} } } } };
  let staged;
  const messages = (async function* () {
    yield { type: 'RECORD', record: { stream: 'items', data: { id: 1, document: { value: { a: 1 } } }, emitted_at: 1 } };
    yield { type: 'RECORD', record: { stream: 'items', data: { id: 1, document: { value: null } }, emitted_at: 2 } };
    yield { type: 'STATE', state };
  }());
  const states = await write(catalog('append_dedup', jsonSchema), messages);
  staged = events.find((e) => e[0] === 'load');
  assert.match(staged[1], /^_airbyte_tmp_/u);
  assert.equal(staged[3].createDisposition, 'CREATE_NEVER');
  const query = events.find((e) => e[0] === 'query')[1];
  assert.match(query, /MERGE .*ROW_NUMBER\(\) OVER \(PARTITION BY `id` ORDER BY _airbyte_sequence DESC\)/u);
  assert.match(query, /PARSE_JSON/u);
  assert.deepEqual(states, [state]);
  assert.ok(events.some((e) => e[0] === 'delete-table' && e[1] === staged[1]));
});

test('BigQuery cleans staged files and withholds checkpoints after a failed load', async (t) => {
  const { events, files, tables } = setup(t);
  const messages = (async function* () {
    yield { type: 'RECORD', record: { stream: 'items', data: { id: 1, name: 'one' }, emitted_at: 1 } };
    tables.get('items').load = async () => { throw new Error('load failed'); };
    yield { type: 'STATE', state };
  }());
  let acknowledged = false;
  await assert.rejects(write(catalog(), messages, () => { acknowledged = true; }), /load failed/u);
  assert.equal(acknowledged, false);
  assert.equal(files.size, 0);
  assert.ok(events.some((e) => e[0] === 'delete-file'));
});
