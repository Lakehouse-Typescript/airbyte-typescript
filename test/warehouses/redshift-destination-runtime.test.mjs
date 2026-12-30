import assert from 'node:assert/strict';
import { gunzipSync } from 'node:zlib';
import test from 'node:test';
import { RedshiftDestination } from '../../dist/connectors/redshift-destination.js';

const config = {
  host: 'warehouse.example.com', database: 'warehouse', username: 'user', password: 'password',
  s3_bucket: 'test-bucket', s3_region: 'us-east-1', s3_access_key_id: 'key',
  s3_secret_access_key: 'secret', s3_bucket_path: '/staging/',
};
const schema = { type: 'object', properties: {
  id: { type: 'integer' }, name: { type: ['null', 'string'] },
  amount: { type: 'number' }, date: { type: 'string', format: 'date' },
  details: { type: 'object' }, _ab_cdc_deleted_at: { type: ['null', 'string'] },
  _ab_cdc_truncate: { type: 'boolean' },
} };
const stream = { name: 'Orders', namespace: 'Sales', json_schema: schema, source_defined_primary_key: [['id']] };
const catalog = (mode = 'append', syncMode = 'incremental') => ({ streams: [{
  stream, sync_mode: syncMode, destination_sync_mode: mode, generation_id: 4, minimum_generation_id: 2,
}] });
const row = (data) => ({ type: 'RECORD', record: { stream: 'Orders', namespace: 'Sales', emitted_at: 100, data } });
const state = { type: 'STATE', state: { type: 'STREAM', stream: {
  stream_descriptor: { name: 'Orders', namespace: 'Sales' }, stream_state: { id: 1 },
} } };
async function* messages(...entries) { yield* entries; }
async function collect(iterator) { const values = []; for await (const value of iterator) values.push(value); return values; }

function warehouse(options = {}) {
  const queries = [];
  const objects = new Map();
  const uploaded = [];
  let closed = 0;
  let destroyed = 0;
  const db = {
    async connect() {},
    async end() { closed++; },
    async query(sql, params = []) {
      queries.push({ sql, params });
      if (options.fail && sql.includes(options.fail)) throw new Error('database failure');
      if (sql.includes('information_schema.tables')) return { rowCount: options.exists ? 1 : 0, rows: [] };
      if (sql.includes('information_schema.columns')) return { rows: [{ column_name: 'id' }] };
      if (sql.includes('SELECT DISTINCT')) {
        const last = Number(sql.match(/> (\d+)/u)[1]);
        const runs = new Map();
        for (const record of uploaded.flat()) {
          if (record.airbyte_internal_run > last) runs.set(record.airbyte_internal_run, record.airbyte_internal_signature);
        }
        return { rows: [...runs].sort(([a], [b]) => a - b).map(([run_id, signature]) => ({ run_id, signature })) };
      }
      return { rowCount: 0, rows: [] };
    },
  };
  const s3 = {
    config: { endpoint: async () => new URL('http://localhost/'), forcePathStyle: true },
    async send(command) {
      const input = command.input;
      if (command.constructor.name === 'PutObjectCommand') {
        if (options.failUpload) throw new Error('upload failure');
        const body = Buffer.from(input.Body);
        objects.set(input.Key, body);
        if (input.ContentEncoding === 'gzip') uploaded.push(gunzipSync(body).toString().trim().split('\n').map(JSON.parse));
        return {};
      }
      if (command.constructor.name === 'DeleteObjectsCommand') {
        for (const { Key } of input.Delete.Objects) objects.delete(Key);
        return options.failDelete ? { Errors: [{ Code: 'AccessDenied' }] } : {};
      }
      throw new Error('Unexpected S3 command ' + command.constructor.name);
    },
    destroy() { destroyed++; },
  };
  const destination = new RedshiftDestination({ clientFactory: () => db, s3ClientFactory: () => s3 });
  return { destination, queries, objects, uploaded, closed: () => closed, destroyed: () => destroyed };
}

test('Redshift checks access and clears existing tables', async () => {
  const store = warehouse({ exists: true });
  assert.equal((await store.destination.check(config)).status, 'SUCCEEDED');
  assert.equal(store.objects.size, 0);
  await store.destination.clear(config, catalog());
  assert.ok(store.queries.some(({ sql }) => sql === 'DELETE FROM "sales"."orders"'));
  assert.ok(store.queries.some(({ sql }) => sql === 'COMMIT'));
  assert.equal(store.closed(), 2);
  const failed = warehouse({ fail: 'DELETE FROM' , exists: true });
  await assert.rejects(failed.destination.clear(config, catalog()), /database failure/u);
  assert.ok(failed.queries.some(({ sql }) => sql === 'ROLLBACK'));
  assert.equal((await store.destination.check({ ...config, ssl_mode: 'invalid' })).status, 'FAILED');
});

test('Redshift stages append records before acknowledging checkpoints', async () => {
  const store = warehouse();
  const logs = [];
  const result = await collect(store.destination.write(config, catalog(), messages(
    row({ id: 1, name: 'One', amount: 1.2, date: '2024-01-01', details: { a: true } }),
    { type: 'LOG', log: { level: 'INFO', message: 'hello' } }, state, row({ id: 2 }),
  ), (message) => logs.push(message)));
  assert.deepEqual(result, [state.state]);
  assert.equal(logs[0].type, 'LOG');
  assert.equal(store.uploaded.length, 2);
  assert.deepEqual(store.uploaded.flat().map(({ id }) => id), [1, 2]);
  assert.equal(store.uploaded[0][0]._airbyte_generation_id, 4);
  assert.ok(store.queries.some(({ sql }) => sql.includes("FORMAT AS JSON 'auto' GZIP")));
  assert.ok(store.queries.some(({ sql }) => sql.includes('DECIMAL(38,9)') && sql.includes('DATE') && sql.includes('SUPER')));
  assert.equal(store.objects.size, 0);
  assert.equal(store.closed(), 1);
  assert.equal(store.destroyed(), 1);
});

for (const exists of [false, true]) {
  test(`Redshift swaps an overwrite table when it ${exists ? 'exists' : 'is new'}`, async () => {
    const store = warehouse({ exists });
    assert.deepEqual(await collect(store.destination.write(config, catalog('overwrite'), messages(row({ id: 1 }), state))), [state.state]);
    const sql = store.queries.map((entry) => entry.sql).join('\n');
    assert.match(sql, /RENAME TO "orders"/u);
    if (exists) assert.match(sql, /ALTER TABLE "sales"\."orders" RENAME TO/u);
    assert.equal(store.objects.size, 0);
  });
}

test('Redshift applies partial updates, deletes and truncation for dedup streams', async () => {
  const store = warehouse();
  const result = await collect(store.destination.write(config, catalog('append_dedup'), messages(
    row({ id: 1, name: 'One' }), row({ id: 2, _ab_cdc_deleted_at: '2024-01-01' }),
    row({ _ab_cdc_truncate: true }), row({ id: 3, name: 'Three' }), state,
  )));
  assert.deepEqual(result, [state.state]);
  const sql = store.queries.map((entry) => entry.sql).join('\n');
  assert.match(sql, /DELETE FROM "sales"\."orders"/u);
  assert.match(sql, /MERGE INTO "sales"\."orders"/u);
  assert.match(sql, /_airbyte_generation_id" < \$1/u);
  assert.equal(store.objects.size, 0);
});

test('Redshift rejects invalid data and rolls back a failed copy', async () => {
  const missingKey = warehouse();
  await assert.rejects(collect(missingKey.destination.write(config, catalog('append_dedup'), messages(row({ name: 'Missing' })))), /primary key/u);
  const unknown = warehouse();
  await assert.rejects(collect(unknown.destination.write(config, catalog(), messages({
    type: 'RECORD', record: { stream: 'other', emitted_at: 1, data: {} },
  }))), /unconfigured stream/u);
  const broken = warehouse({ fail: 'COPY ' });
  await assert.rejects(collect(broken.destination.write(config, catalog(), messages(row({ id: 1 }), state))), /write could not complete/u);
  assert.ok(broken.queries.some(({ sql }) => sql === 'ROLLBACK'));
  assert.equal(broken.objects.size, 0);
});
