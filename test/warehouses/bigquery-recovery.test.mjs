import assert from 'node:assert/strict';
import test from 'node:test';
import { BigQuery } from '@google-cloud/bigquery';
import { BigQueryDestination } from '../../dist/connectors/bigquery.js';

const config = { project_id: 'project', dataset_id: 'dataset', dataset_location: 'US', loading_method: 'batched_inserts' };
const fields = [{ name: 'id', type: 'INT64', mode: 'NULLABLE' }];
const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { id: 1 } } };

async function write(mode, onMessage) {
  const catalog = { streams: [{ stream: { name: 'items', json_schema: { type: 'object', properties: { id: { type: 'integer' } } } },
    sync_mode: 'full_refresh', destination_sync_mode: mode }] };
  const messages = (async function* () {
    yield { type: 'RECORD', record: { stream: 'items', data: { id: 1 }, emitted_at: 1 } };
    yield { type: 'STATE', state };
  }());
  const states = [];
  for await (const value of new BigQueryDestination().write(config, catalog, messages, onMessage)) states.push(value);
  return states;
}

function setup(t, options = {}) {
  const events = [];
  let expiration = '0';
  const target = { exists: async () => [options.targetExists ?? true],
    getMetadata: async () => [{ schema: { fields: options.targetFields ?? fields }, etag: 'target' }],
    setMetadata: async (patch) => { events.push(['target-patch', patch]); throw Object.assign(new Error('conflict'), { code: 412 }); },
    insert: async (rows) => { events.push(['target-insert', rows]); },
  };
  const replacement = { id: 'replacement', exists: async () => [!options.expired],
    getMetadata: async () => [{ schema: { fields: options.drift ? [] : fields }, expirationTime: expiration }],
    setMetadata: async (patch) => { expiration = patch.expirationTime; events.push(['refresh', patch]); },
    insert: async (rows) => { events.push(['insert', rows]); },
    delete: async () => { events.push(['delete']); },
  };
  const dataset = { exists: async () => [true], table: () => target,
    createTable: async (id) => {
      if (id === 'items') {
        events.push(['create-race']);
        throw Object.assign(new Error('already exists'), { code: 409 });
      }
      return [replacement];
    },
  };
  target.dataset = replacement.dataset = dataset;
  t.mock.method(BigQuery.prototype, 'dataset', () => dataset);
  t.mock.method(BigQuery.prototype, 'createQueryJob', async ({ query }) => {
    events.push(['query', query]);
    if (options.queryFailure && query.startsWith('BEGIN TRANSACTION')) throw new Error('publish failed');
    return [{ getQueryResults: async () => [[]], cancel: async () => {} }];
  });
  return events;
}

test('refreshes a replacement expiration before publishing and acknowledges afterward', async (t) => {
  const events = setup(t);
  assert.deepEqual(await write('overwrite', () => events.push(['ack'])), [state]);
  assert.deepEqual(events.map(([kind]) => kind), ['refresh', 'query', 'insert', 'query', 'ack', 'delete']);
  assert.ok(Number(events[0][1].expirationTime) > Date.now());
  assert.match(events[1][1], /^TRUNCATE TABLE .*_airbyte_replace_/u);
  assert.match(events[3][1], /BEGIN TRANSACTION.*TRUNCATE TABLE.*COMMIT TRANSACTION/u);
});

for (const [options, expected] of [
  [{ expired: true }, /replacement table expired/u],
  [{ drift: true }, /replacement table schema changed/u],
  [{ queryFailure: true }, /publish failed/u],
]) {
  test(`cleans a replacement and withholds state after ${expected.source}`, async (t) => {
    const events = setup(t, options);
    await assert.rejects(write('overwrite', () => events.push(['ack'])), expected);
    assert.equal(events.filter(([kind]) => kind === 'delete').length, 1);
    assert.equal(events.some(([kind]) => kind === 'ack'), false);
  });
}

test('handles a concurrent table creation before inserting', async (t) => {
  const events = setup(t, { targetExists: false });
  assert.deepEqual(await write('append', () => events.push(['ack'])), [state]);
  assert.deepEqual(events.map(([kind]) => kind), ['create-race', 'target-insert', 'ack']);
});

test('stops after repeated schema conflicts and withholds state', async (t) => {
  const events = setup(t, { targetFields: [] });
  await assert.rejects(write('append', () => events.push(['ack'])), /conflict/u);
  assert.deepEqual(events.map(([kind]) => kind), ['target-patch', 'target-patch', 'target-patch']);
});
