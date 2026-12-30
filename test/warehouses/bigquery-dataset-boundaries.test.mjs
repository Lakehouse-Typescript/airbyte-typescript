import assert from 'node:assert/strict';
import test from 'node:test';
import { BigQuery } from '@google-cloud/bigquery';
import { BigQueryDestination, BigQuerySource } from '../../dist/connectors/bigquery.js';

const config = { project_id: 'project', dataset_id: 'dataset', dataset_location: 'EU', loading_method: 'batched_inserts' };
const catalog = { streams: [{ stream: { name: 'items', json_schema: { type: 'object',
  properties: { id: { type: 'integer' } } } }, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };

async function write(settings) {
  const messages = (async function* () {})();
  const states = [];
  for await (const state of new BigQueryDestination().write(settings, catalog, messages)) states.push(state);
  return states;
}

test('creates a missing BigQuery dataset and tolerates concurrent creation', async (t) => {
  const calls = [];
  const dataset = { exists: async () => [false], table: () => ({}) };
  t.mock.method(BigQuery.prototype, 'dataset', (id, options) => {
    calls.push(['dataset', id, options]);
    return dataset;
  });
  let failure;
  t.mock.method(BigQuery.prototype, 'createDataset', async (id, options) => {
    calls.push(['create', id, options]);
    if (failure) throw failure;
    return [dataset];
  });
  for (const error of [undefined, Object.assign(new Error('already exists'), { code: 409 })]) {
    failure = error;
    assert.deepEqual(await write(config), []);
    assert.deepEqual(calls.splice(0, 2), [
      ['dataset', 'dataset', { projectId: 'project', location: 'EU' }],
      ['create', 'dataset', { projectId: 'project', location: 'EU' }],
    ]);
  }
  failure = Object.assign(new Error('creation failed'), { code: 403 });
  await assert.rejects(write(config), /creation failed/u);
});

test('reports invalid BigQuery credentials and loading settings before connecting', async () => {
  for (const credentials_json of ['{', 'null', '{}', '{"type":"service_account","client_email":"x"}']) {
    const settings = { ...config, credentials_json };
    assert.equal((await new BigQueryDestination().check(settings)).status, 'FAILED');
    assert.equal((await new BigQuerySource().check(settings)).status, 'FAILED');
    await assert.rejects(write(settings), /credentials_json/u);
  }
  await assert.rejects(write({ ...config, loading_method: 'invalid' }), /loading_method/u);
  await assert.rejects(write({ ...config, loading_method: 'gcs_staging', gcs_bucket: '' }), /gcs_bucket/u);
});
