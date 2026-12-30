import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import { randomUUID } from 'node:crypto';
import pg from 'pg';
import { compileStreamMappers, StreamMapperError } from '../../dist/control-plane/stream-mappers.js';
import { SqliteDestination } from '../../dist/connectors/sqlite.js';
import { PostgresSource } from '../../dist/connectors/postgres.js';

const filter = { name: 'row-filtering', config: {
  conditions: { type: 'EQUAL', fieldName: 'status', comparisonValue: 'active' },
} };

function catalog(mode = 'append_dedup', mappers = [filter]) {
  return { streams: [{ stream: { name: 'items', source_defined_primary_key: [['id']],
    json_schema: { type: 'object', properties: {
      id: { type: 'integer' }, status: { type: ['string', 'null'] },
      _ab_cdc_lsn: { type: 'string' }, _ab_cdc_updated_at: { type: 'string' },
      _ab_cdc_deleted_at: { type: ['string', 'null'] }, _ab_cdc_truncate: { type: 'boolean' },
    } }, supported_sync_modes: ['incremental'] }, sync_mode: 'incremental', destination_sync_mode: mode, mappers }] };
}

function record(id, status, time, extra = {}) {
  return { stream: 'items', emitted_at: 1, data: {
    ...(id === undefined ? {} : { id }), ...(status === undefined ? {} : { status }),
    _ab_cdc_lsn: String(time), _ab_cdc_updated_at: `2026-12-15T00:00:0${time}Z`,
    _ab_cdc_deleted_at: null, ...extra,
  } };
}

test('keyed CDC filtering removes rows that stop matching and preserves deletes and truncates', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-cdc-filter-'));
  const path = join(directory, 'target.sqlite');
  const plan = compileStreamMappers(catalog());
  async function write(records) {
    async function* messages() {
      for (const entry of records) {
        const mapped = plan.transformRecord(entry);
        if (mapped !== undefined) yield { type: 'RECORD', record: mapped };
      }
    }
    for await (const _state of new SqliteDestination().write({ path }, plan.destinationCatalog, messages())) {}
  }
  function rows() {
    const db = new Database(path, { readonly: true });
    try { return db.prepare('SELECT id, status FROM items ORDER BY id').all(); } finally { db.close(); }
  }
  try {
    await write([record(1, 'active', 1), record(2, 'active', 2)]);
    assert.deepEqual(rows(), [{ id: 1, status: 'active' }, { id: 2, status: 'active' }]);
    await write([record(1, 'inactive', 3), record(2, undefined, 4, { _ab_cdc_deleted_at: '2026-12-15T00:00:04Z' })]);
    assert.deepEqual(rows(), []);
    await write([record(1, 'active', 5)]);
    assert.deepEqual(rows(), [{ id: 1, status: 'active' }]);
    await write([record(undefined, undefined, 6, { _ab_cdc_truncate: true })]);
    assert.deepEqual(rows(), []);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('append filtering keeps ordinary event semantics', () => {
  const plan = compileStreamMappers(catalog('append'));
  assert.equal(plan.transformRecord(record(1, 'inactive', 1)), undefined);
  assert.equal(plan.transformRecord(record(1, undefined, 2, { _ab_cdc_deleted_at: 'deleted' })), undefined);
});

test('keyed CDC filtering requires a source timestamp for a synthetic delete', () => {
  const plan = compileStreamMappers(catalog());
  assert.throws(() => plan.transformRecord({ stream: 'items', emitted_at: 1, data: { id: 1, status: 'inactive' } }),
    /CDC.*timestamp/u);
  assert.throws(() => plan.transformRecord(record(1, undefined, 1)), /CDC.*fields on live records/u);
});

test('ordered CDC filters preserve the first synthetic delete', () => {
  const plan = compileStreamMappers(catalog('append_dedup', [filter, {
    name: 'row-filtering', config: { conditions: { type: 'EQUAL', fieldName: 'other', comparisonValue: 'yes' } },
  }]));
  const mapped = plan.transformRecord(record(1, 'inactive', 3));
  assert.equal(mapped.data._ab_cdc_deleted_at, '2026-12-15T00:00:03Z');
});

test('keyed CDC mappings preserve control fields', () => {
  const input = catalog('append_dedup', [{ name: 'field-filtering', config: { targetField: '_ab_cdc_deleted_at' } }]);
  assert.throws(() => compileStreamMappers(input), (error) => error instanceof StreamMapperError && /CDC/u.test(error.message));
});

test('PostgreSQL CDC row filtering maintains the keyed SQLite view', {
  skip: !process.env.AIRBYTE_TEST_POSTGRES_CDC_URL, timeout: 90000,
}, async () => {
  const connectionString = process.env.AIRBYTE_TEST_POSTGRES_CDC_URL;
  const url = new URL(connectionString);
  const suffix = randomUUID().replaceAll('-', '');
  const schema = 'ab_filter_' + suffix;
  const slot = 'ab_slot_' + suffix;
  const publication = 'ab_pub_' + suffix;
  const config = { host: url.searchParams.get('host') ?? url.hostname, port: Number(url.port || 5432),
    database: decodeURIComponent(url.pathname.slice(1)), username: decodeURIComponent(url.username),
    ssl_mode: 'disable', schemas: [schema], replication_method: { method: 'CDC', replication_slot: slot, publication },
    ...(url.password ? { password: decodeURIComponent(url.password) } : {}) };
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-pg-filter-'));
  const path = join(directory, 'target.sqlite');
  const admin = new pg.Pool({ connectionString });
  const source = new PostgresSource();
  try {
    await admin.query(`CREATE SCHEMA ${schema}`);
    await admin.query(`CREATE TABLE ${schema}.items (id integer PRIMARY KEY, status text)`);
    await admin.query(`INSERT INTO ${schema}.items VALUES (1, 'active'), (2, 'active')`);
    await admin.query(`CREATE PUBLICATION ${publication} FOR TABLE ${schema}.items`);
    await admin.query('SELECT * FROM pg_create_logical_replication_slot($1, $2)', [slot, 'pgoutput']);
    const catalog = { streams: (await source.discover(config)).streams.map((stream) => ({ stream,
      sync_mode: 'incremental', destination_sync_mode: 'append_dedup', primary_key: [['id']],
      destination_object_name: 'items', mappers: [filter] })) };
    const plan = compileStreamMappers(catalog);
    async function sync(checkpoint) {
      async function* messages() {
        for await (const message of source.read(config, catalog, checkpoint ? [checkpoint] : undefined,
          AbortSignal.timeout(75000))) {
          if (message.type !== 'RECORD') { yield message; continue; }
          const mapped = plan.transformRecord(message.record);
          if (mapped !== undefined) yield { ...message, record: mapped };
        }
      }
      let next;
      for await (const state of new SqliteDestination().write({ path }, plan.destinationCatalog, messages())) next = state;
      assert.ok(next);
      return next;
    }
    function rows() {
      const db = new Database(path, { readonly: true });
      try { return db.prepare('SELECT id, status FROM items ORDER BY id').all(); } finally { db.close(); }
    }
    let checkpoint = await sync();
    assert.deepEqual(rows(), [{ id: 1, status: 'active' }, { id: 2, status: 'active' }]);
    await admin.query(`UPDATE ${schema}.items SET status = 'inactive' WHERE id = 1`);
    await admin.query(`DELETE FROM ${schema}.items WHERE id = 2`);
    checkpoint = await sync(checkpoint);
    assert.deepEqual(rows(), []);
    await admin.query(`UPDATE ${schema}.items SET status = 'active' WHERE id = 1`);
    checkpoint = await sync(checkpoint);
    assert.deepEqual(rows(), [{ id: 1, status: 'active' }]);
    await admin.query(`TRUNCATE ${schema}.items`);
    await sync(checkpoint);
    assert.deepEqual(rows(), []);
  } finally {
    try {
      await admin.query('SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1 AND NOT active', [slot]);
      await admin.query(`DROP PUBLICATION IF EXISTS ${publication}`);
      await admin.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    } finally {
      await admin.end();
      await rm(directory, { recursive: true, force: true });
    }
  }
});
