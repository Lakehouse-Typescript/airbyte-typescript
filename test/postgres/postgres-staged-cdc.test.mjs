import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { PostgresDestination } from '../../dist/connectors/postgres.js';

const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;
const options = { skip: !connectionString };
const deleted = { _ab_cdc_deleted_at: { type: ['string', 'null'] } };
const key = { tenant: 'a', id: 1 };
const other = { tenant: 'b', id: 1 };

async function fixture(t, batchSize, markers = deleted) {
  const url = new URL(connectionString);
  const namespace = 'airbyte_stage_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString });
  t.after(async () => {
    try { await admin.query(`DROP SCHEMA IF EXISTS "${namespace}" CASCADE`); }
    finally { await admin.end(); }
  });
  const config = {
    host: url.searchParams.get('host') ?? url.hostname, port: Number(url.port || 5432),
    database: decodeURIComponent(url.pathname.slice(1)), username: decodeURIComponent(url.username),
    ssl_mode: 'disable', write_batch_size: batchSize,
    ...(url.password ? { password: decodeURIComponent(url.password) } : {}),
  };
  const stream = { name: 'items', namespace, source_defined_primary_key: [['tenant'], ['id']],
    json_schema: { type: 'object', additionalProperties: true, properties: {
      tenant: { type: 'string' }, id: { type: 'integer' }, value: { type: 'string' }, ...markers,
    } } };
  const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'items', namespace },
    stream_state: { cursor: 42 } } };
  const table = `"${namespace}".items`;
  const read = async (columns = '*') =>
    (await admin.query(`SELECT ${columns} FROM ${table} ORDER BY tenant, id`)).rows;
  async function write(rows, generation = 1, interrupt = false) {
    const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup',
      generation_id: generation, minimum_generation_id: generation }] };
    async function* messages() {
      for (const data of rows) yield { type: 'RECORD', record: { stream: 'items', namespace, emitted_at: 1, data } };
      yield { type: 'STATE', state };
      if (interrupt) throw new Error('refresh interrupted');
    }
    const observed = [];
    for await (const checkpoint of new PostgresDestination().write(config, catalog, messages())) {
      assert.equal(interrupt, false, 'checkpoint preceded publication');
      observed.push(checkpoint);
    }
    assert.deepEqual(observed, [state]);
  }
  return { admin, namespace, table, read, write };
}

for (const batchSize of [1, 100]) {
  test(`PostgreSQL starts a fresh row after a staged delete, batch size ${batchSize}`, options, async (t) => {
    const { read, write } = await fixture(t, batchSize);
    for (const generation of [1, 2]) {
      await write([
        { ...key, value: 'old', extra: 'private' },
        { ...other, value: 'existing', extra: 'keep' },
        { ...other, id: 2, value: 'removed' },
      ]);
      const changes = [
        { ...key, extra: 'intermediate' },
        { ...key, _ab_cdc_deleted_at: 'first', extra: 'before image' },
        { ...key, _ab_cdc_deleted_at: 'again' },
        { ...key, value: 'new' },
        { ...other, value: 'updated' },
        { ...other, id: 2, _ab_cdc_deleted_at: 'deleted' },
      ];
      if (generation === 2) {
        const before = await read();
        await assert.rejects(write(changes, generation, true), /refresh interrupted/u);
        await assert.rejects(write([changes[1], { ...key, extra: 'partial' }], generation), /no destination baseline/u);
        assert.deepEqual(await read(), before);
      }
      await write(changes, generation);
      assert.deepEqual(await read('tenant, id::integer, value, extra, _ab_cdc_deleted_at'), [
        { ...key, value: 'new', extra: null, _ab_cdc_deleted_at: null },
        { ...other, value: 'updated', extra: 'keep', _ab_cdc_deleted_at: null },
      ]);
    }
  });

  test(`PostgreSQL preserves fields first seen late in a refresh, batch size ${batchSize}`, options, async (t) => {
    const { read, write } = await fixture(t, batchSize, {});
    await write([
      { ...key, value: 'old', extra: 'keep', _ab_cdc_deleted_at: 'ordinary', _ab_cdc_truncate: true },
      { ...other, value: 'old', extra: 'clear' },
    ]);
    await write([
      { ...key, value: 'updated' },
      { ...other, value: 'second', extra: null, _ab_cdc_deleted_at: 'text', _ab_cdc_truncate: false, added: 'new' },
    ], 2);
    assert.deepEqual(await read('tenant, value, extra, _ab_cdc_deleted_at, _ab_cdc_truncate, added'), [
      { tenant: 'a', value: 'updated', extra: 'keep', _ab_cdc_deleted_at: 'ordinary', _ab_cdc_truncate: true, added: null },
      { tenant: 'b', value: 'second', extra: null, _ab_cdc_deleted_at: 'text', _ab_cdc_truncate: false, added: 'new' },
    ]);
  });
}

test('PostgreSQL rolls back staged deletes and schema additions on a failed publication', options, async (t) => {
  const { admin, namespace, table, read, write } = await fixture(t, 1);
  await admin.query(`CREATE SCHEMA "${namespace}"`);
  await admin.query(`CREATE TABLE ${table} (tenant text, id integer, value text CHECK (value <> 'reject'),
    label text DEFAULT 'fresh', computed integer GENERATED ALWAYS AS (id + 1) STORED, PRIMARY KEY (tenant, id))`);
  await write([{ ...key, value: 'before' }, { ...other, value: 'other' }]);
  await admin.query(`UPDATE ${table} SET label = 'original'`);
  const before = await read();
  const changes = [{ ...key, _ab_cdc_deleted_at: 'deleted' }, { ...key, value: 'reject', added: 'new' },
    { ...other, value: 'updated' }];
  await assert.rejects(write(changes, 2), /check constraint/u);
  assert.deepEqual(await read(), before);
  changes[1].value = 'new';
  await write(changes, 2);
  assert.deepEqual(await read('tenant, value, label, computed, added'), [
    { tenant: 'a', value: 'new', label: 'fresh', computed: 2, added: 'new' },
    { tenant: 'b', value: 'updated', label: 'original', computed: 2, added: null },
  ]);
  const tables = await admin.query('SELECT table_name FROM information_schema.tables WHERE table_schema = $1', [namespace]);
  assert.deepEqual(tables.rows.map(row => row.table_name), ['items']);
});

test('PostgreSQL applies defaults per inserted row and preserves explicit nulls during publication', options, async (t) => {
  const { admin, namespace, table, read, write } = await fixture(t, 1);
  await admin.query(`CREATE SCHEMA "${namespace}"`);
  await admin.query(`CREATE SEQUENCE "${namespace}".sequence`);
  await admin.query(`CREATE TABLE ${table} (tenant text, id integer, value text, label text DEFAULT 'fresh',
    ticket integer DEFAULT nextval('"${namespace}".sequence'), PRIMARY KEY (tenant, id))`);
  await write([{ ...key, value: 'old', label: 'private' }, { ...other, value: 'existing' }]);
  const changes = [
    { ...key, _ab_cdc_deleted_at: 'gone' },
    { ...key, value: 'new' },
    { ...other, value: 'updated', label: 'explicit' },
    { ...other, id: 2, value: 'null', label: null, ticket: 10 },
    { ...other, id: 3, value: 'partial', ticket: 11 },
    { ...other, id: 3, label: 'added later' },
    { ...other, id: 3, value: 'last' },
  ];
  await assert.rejects(write(changes, 2, true), /refresh interrupted/u);
  await write(changes, 2);
  assert.deepEqual(await read('tenant, id, value, label, ticket'), [
    { ...key, value: 'new', label: 'fresh', ticket: 3 },
    { ...other, value: 'updated', label: 'explicit', ticket: 2 },
    { ...other, id: 2, value: 'null', label: null, ticket: 10 },
    { ...other, id: 3, value: 'last', label: 'added later', ticket: 11 },
  ]);
  assert.equal((await admin.query(`SELECT last_value::integer FROM "${namespace}".sequence`)).rows[0].last_value, 3);
});
