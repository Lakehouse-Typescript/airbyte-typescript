import assert from 'node:assert/strict';
import test from 'node:test';
import { BigQuery } from '@google-cloud/bigquery';
import { Storage } from '@google-cloud/storage';
import { BigQueryDestination } from '../../dist/connectors/bigquery.js';

const fields = [{ name: 'id', type: 'INT64' }];
const stream = { name: 'items', json_schema: { type: 'object', properties: { id: { type: 'integer' } } } };
const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: {} } };

for (const loading_method of ['batched_inserts', 'gcs_staging']) {
  for (const destination_sync_mode of ['overwrite', 'append_dedup']) {
    test(`BigQuery publishes an empty ${destination_sync_mode} refresh with ${loading_method}`, async (t) => {
      const events = [];
      const table = (id) => ({ id, exists: async () => [true],
        getMetadata: async () => [{ schema: { fields } }],
        delete: async () => { events.push(['delete', id]); } });
      const dataset = { exists: async () => [true], table,
        createTable: async (id) => { events.push(['create', id]); return [table(id)]; } };
      t.mock.method(BigQuery.prototype, 'dataset', () => dataset);
      t.mock.method(Storage.prototype, 'bucket', () => ({}));
      t.mock.method(BigQuery.prototype, 'createQueryJob', async ({ query }) => {
        events.push(['query', query]);
        return [{ getQueryResults: async () => [[]] }];
      });
      async function* messages() { yield { type: 'STATE', state }; }
      const catalog = { streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode,
        ...(destination_sync_mode === 'append_dedup' ? { primary_key: [['id']] } : {}) }] };
      const config = { project_id: 'project', dataset_id: 'dataset', dataset_location: 'US', loading_method, gcs_bucket: 'bucket' };
      const states = [];
      for await (const value of new BigQueryDestination().write(config, catalog, messages(), () => events.push(['ack']))) {
        states.push(value);
      }
      assert.deepEqual(states, [state]);
      const replacement = events.find(([kind]) => kind === 'create')[1];
      const queries = events.filter(([kind]) => kind === 'query').map(([, query]) => query);
      assert.ok(queries.some((query) => query.startsWith('BEGIN TRANSACTION')
        && query.includes('TRUNCATE TABLE `project.dataset.items`') && query.includes(replacement)));
      assert.ok(events.findIndex(([kind, query]) => kind === 'query' && query.startsWith('BEGIN TRANSACTION'))
        < events.findIndex(([kind]) => kind === 'ack'));
      assert.ok(events.some(([kind, id]) => kind === 'delete' && id === replacement));
    });
  }
}
