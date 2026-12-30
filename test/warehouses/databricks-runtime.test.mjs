import assert from 'node:assert/strict';
import { access, readFile } from 'node:fs/promises';
import test from 'node:test';
import { DatabricksDestination } from '../../dist/connectors/databricks-destination.js';

const config = { hostname: 'workspace.example', http_path: '/sql/warehouse', database: 'Catalog',
  schema: 'Public', authentication: { auth_type: 'Personal Access Token', personal_access_token: 'token' },
  write_batch_size: 2 };
const stream = { name: 'Items', namespace: 'Sales', json_schema: { type: 'object', properties: {
  id: { type: 'integer' }, amount: { type: 'number' }, active: { type: 'boolean' },
  day: { type: 'string', format: 'date' }, at: { type: 'string', format: 'date-time' },
  local: { type: 'string', format: 'timestamp_without_timezone' },
  details: { type: 'object' }, tags: { type: 'array' }, unknown: {},
} }, source_defined_primary_key: [['id']] };
const configured = (mode = 'append', overrides = {}) => ({ stream, sync_mode: 'incremental',
  destination_sync_mode: mode, ...overrides });
const catalog = (...streams) => ({ streams });
const record = (data) => ({ type: 'RECORD', record: { stream: 'Items', namespace: 'Sales',
  emitted_at: 1700000000000, data } });
const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'Items', namespace: 'Sales' },
  stream_state: { cursor: 2 } } };

function workspace({ rows = () => [], fail = () => false } = {}) {
  const calls = [], uploads = [], connections = [];
  let sessionsClosed = 0, clientsClosed = 0, operationsClosed = 0;
  const session = {
    async executeStatement(sql, options) {
      calls.push({ sql, options });
      const put = /^PUT '([^']+)' INTO '([^']+)'/u.exec(sql);
      if (put) uploads.push({ file: put[1], volume: put[2], contents: await readFile(put[1], 'utf8') });
      if (fail(sql)) throw new Error('workspace failure');
      return { async finished() {}, async fetchAll() { return rows(sql, options); },
        async close() { operationsClosed++; } };
    },
    async close() { sessionsClosed++; },
  };
  const client = { async connect(options) { connections.push(options); },
    async openSession(options) { connections.push(options); return session; },
    async close() { clientsClosed++; } };
  return { destination: new DatabricksDestination({ clientFactory: () => client }),
    calls, uploads, connections, counts: () => ({ sessionsClosed, clientsClosed, operationsClosed }) };
}

async function collect(destination, settings, streams, entries, onMessage, signal) {
  async function* messages() { yield* entries; }
  const result = [];
  for await (const ack of destination.write(settings, streams, messages(), onMessage, signal)) result.push(ack);
  return result;
}

test('Databricks checks access and removes its probe on success and failure', async () => {
  const good = workspace();
  assert.equal((await good.destination.check(config)).status, 'SUCCEEDED');
  assert.equal(good.connections[0].authType, 'access-token');
  assert.deepEqual(good.connections[1], { initialCatalog: 'Catalog', configuration: { timezone: 'UTC' } });
  assert.ok(good.calls.some(({ sql }) => sql.startsWith('CREATE VOLUME')));
  assert.ok(good.calls.some(({ sql }) => sql.startsWith('REMOVE')));
  assert.equal(good.uploads[0].contents, '{"connected":true}\n');
  await assert.rejects(access(good.uploads[0].file));
  assert.equal(good.counts().sessionsClosed, 1);
  assert.equal(good.counts().clientsClosed, 1);
  const bad = workspace({ fail: (sql) => sql.startsWith('PUT') });
  assert.equal((await bad.destination.check(config)).status, 'FAILED');
  assert.ok(bad.calls.some(({ sql }) => sql.startsWith('REMOVE')));
  await assert.rejects(access(bad.uploads[0].file));
  assert.equal(bad.counts().clientsClosed, 1);
});

test('Databricks evolves columns, stages typed batches and acknowledges append checkpoints', async () => {
  const fixture = workspace({ rows: (sql) => sql.includes('information_schema.columns') ? [
    { column_name: 'ID', full_data_type: 'INT' }, { column_name: 'amount', data_type: 'decimal(38, 10)' },
    { column_name: 'active', full_data_type: 'BOOLEAN' }, { column_name: null, full_data_type: 'STRING' },
  ] : [] });
  const observed = [];
  const settings = { ...config, port: '8443', purge_staging_data: false,
    authentication: { auth_type: 'OAuth2.0', client_id: 'client', client_secret: 'secret' } };
  const entries = [record({ id: 1, amount: 1.2, active: true, day: '2026-12-17', at: '2026-12-17T00:00:00Z',
    local: '2026-12-17T00:00:00', details: { nested: 1 }, tags: ['a'], unknown: { x: true } }),
  record({ id: 2 }), { type: 'LOG', log: { level: 'INFO', message: 'hello' } }, { type: 'STATE', state }];
  assert.deepEqual(await collect(fixture.destination, settings, catalog(configured()), entries,
    (message) => observed.push(message)), [state]);
  assert.equal(fixture.connections[0].authType, 'databricks-oauth');
  assert.equal(fixture.connections[0].port, 8443);
  const sql = fixture.calls.map((call) => call.sql);
  assert.ok(sql.some((statement) => statement.includes('ALTER COLUMN `id` TYPE BIGINT')));
  assert.ok(sql.some((statement) => statement.includes('ADD COLUMNS (`day` DATE)')));
  assert.ok(sql.some((statement) => statement.includes('ADD COLUMNS (`local` TIMESTAMP_NTZ)')));
  assert.ok(sql.some((statement) => statement.includes('ADD COLUMNS (`at` TIMESTAMP)')));
  assert.equal(sql.filter((statement) => statement.startsWith('COPY INTO')).length, 1);
  assert.equal(sql.filter((statement) => statement.startsWith('REMOVE')).length, 0);
  assert.deepEqual(observed.map((message) => message.type), ['LOG', 'STATE']);
  const rows = fixture.uploads[0].contents.trim().split('\n').map(JSON.parse);
  assert.equal(rows[0].details, '{"nested":1}');
  assert.equal(rows[0].tags, '["a"]');
  assert.equal(rows[0]._airbyte_generation_id, 0);
  assert.equal(rows[0]._airbyte_extracted_at, '2023-11-14T22:13:20.000Z');
  assert.equal(rows[1].details, null);
  await assert.rejects(access(fixture.uploads[0].file));
});

test('Databricks overwrites only after staging and clears existing tables', async () => {
  const fixture = workspace({ rows: (sql, options) => sql.includes('information_schema.tables')
    && options.ordinalParameters[1] === 'items' ? [{ found: 1 }] : [] });
  const other = { ...stream, name: 'Missing', namespace: 'Sales' };
  await fixture.destination.clear(config, catalog(configured(), configured('append', { stream: other })));
  assert.equal(fixture.calls.filter(({ sql }) => sql.startsWith('TRUNCATE')).length, 1);
  assert.equal(fixture.destination.destinationObjectKey(configured(), config), '["catalog","sales","items"]');
  const observed = [];
  assert.deepEqual(await collect(fixture.destination, config, catalog(configured('overwrite')),
    [record({ id: 1 }), { type: 'STATE', state }], (message) => observed.push(message)), [state]);
  const sql = fixture.calls.map((call) => call.sql);
  const copy = sql.findIndex((statement) => statement.startsWith('COPY INTO'));
  const replace = sql.findIndex((statement) => statement.startsWith('CREATE OR REPLACE'));
  assert.ok(copy >= 0 && replace > copy);
  assert.ok(sql.some((statement) => statement.startsWith('DROP TABLE')));
  assert.ok(sql.some((statement) => statement.startsWith('REMOVE')));
  assert.equal(observed[0].type, 'STATE');
  const broken = workspace({ fail: (statement) => statement.startsWith('COPY INTO') });
  await assert.rejects(collect(broken.destination, config, catalog(configured('overwrite')),
    [record({ id: 1 }), { type: 'STATE', state }]), /could not complete/u);
  assert.ok(broken.calls.some(({ sql }) => sql.startsWith('DROP TABLE')));
  assert.ok(broken.calls.some(({ sql }) => sql.startsWith('REMOVE')));
  assert.equal(broken.counts().clientsClosed, 1);
});

test('Databricks validates settings, targets and primary keys before writing', async () => {
  const fixture = workspace();
  for (const [changes, message] of [
    [{ hostname: 'https://workspace.example' }, /hostname/u], [{ port: '65536' }, /port/u],
    [{ http_path: 'sql' }, /http_path/u], [{ schema: '' }, /schema/u],
    [{ authentication: null }, /authentication/u], [{ authentication: { auth_type: 'other' } }, /auth_type/u],
    [{ authentication: { auth_type: 'OAuth2.0' } }, /client_id/u],
    [{ purge_staging_data: 'yes' }, /purge_staging_data/u], [{ write_batch_size: 0 }, /write_batch_size/u],
  ]) {
    const result = await fixture.destination.check({ ...config, ...changes });
    assert.equal(result.status, 'FAILED');
    assert.match(result.message, message);
  }
  for (const [streams, message] of [
    [[configured('unknown')], /sync mode/u], [[configured(), configured()], /same table/u],
    [[configured('append', { destination_object_name: ' ' })], /non-empty/u],
    [[configured('append', { stream: { ...stream, json_schema: { properties: { _airbyte_meta: { type: 'string' } } } } })],
      /reserved/u],
    [[configured('append_dedup', { primary_key: [['missing']] })], /not present/u],
    [[configured('append_dedup', { primary_key: [['id', 'nested']] })], /top-level/u],
    [[configured('append_dedup', { primary_key: [['id'], ['id']] })], /more than once/u],
    [[configured('append_dedup', { primary_key: [['details']] })], /non-null scalar/u],
    [[configured('append_dedup', { generation_id: -1 })], /generation_id/u],
  ]) {
    await assert.rejects(collect(fixture.destination, config, catalog(...streams), []), message);
  }
  await assert.rejects(collect(fixture.destination, config, catalog(configured()), [
    { type: 'RECORD', record: { stream: 'other', data: {}, emitted_at: 1 } },
  ]), /unconfigured stream/u);
  const controller = new AbortController();
  controller.abort(new Error('cancelled'));
  await assert.rejects(collect(fixture.destination, config, catalog(configured()), [], undefined, controller.signal), /cancelled/u);
});
