import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import pg from 'pg';
import mysql from 'mysql2/promise';
import { PostgresDestination } from '../../dist/connectors/postgres.js';
import { MysqlDestination } from '../../dist/connectors/mysql.js';
import { SqliteDestination } from '../../dist/connectors/sqlite.js';

async function exercise(destination, config, namespace, inspect) {
  const stream = { name: 'items', ...(namespace ? { namespace } : {}), supported_sync_modes: ['incremental'],
    source_defined_primary_key: [['id']], json_schema: { type: 'object', additionalProperties: true, properties: {
      id: { type: 'integer' }, value: { type: 'string' }, detail: { type: ['null', 'string'] }, _ab_cdc_lsn: { type: 'string' },
      _ab_cdc_updated_at: { type: 'string' }, _ab_cdc_deleted_at: { type: ['null', 'string'] },
    } } };
  const configured = { stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup', generation_id: 1 };
  const record = (data) => ({ type: 'RECORD', record: { stream: 'items', ...(namespace ? { namespace } : {}), emitted_at: 1, data } });
  const consume = async (catalog, messages) => {
    const states = [];
    for await (const state of destination.write(config, catalog, messages)) states.push(state);
    return states;
  };
  async function* initial() {
    for (const id of [1, 2, 3, 4]) yield record({ id, value: 'old', detail: `detail ${id}` });
  }
  await consume({ streams: [configured] }, initial());
  const refresh = { streams: [{ ...configured, generation_id: 2, minimum_generation_id: 2 }] };
  async function* updated(fail) {
    yield record({ id: 1, _ab_cdc_deleted_at: '2025-01-01' });
    yield record({ id: 2, value: 'new', extra: 'new column' });
    yield record({ id: 2, extra: 'latest column' });
    yield record({ id: 3, _ab_cdc_deleted_at: '2025-01-01' });
    yield record({ id: 3, value: 'restored', detail: null });
    if (fail) throw new Error('fixture failure');
  }
  await assert.rejects(consume(refresh, updated(true)), /fixture failure/);
  const before = await inspect();
  assert.equal(before.columns.includes('extra'), false);
  assert.deepEqual(before.rows.map(({ id, value }) => [Number(id), value]),
    [[1, 'old'], [2, 'old'], [3, 'old'], [4, 'old']]);
  await consume(refresh, updated(false));
  const after = await inspect();
  assert.equal(after.columns.includes('extra'), true);
  assert.deepEqual(after.rows.map(({ id, value, extra }) => [Number(id), value, extra]),
    [[2, 'new', 'latest column'], [3, 'restored', null]]);
  assert.equal(after.rows[0].detail, 'detail 2');
  assert.equal(after.rows[1].detail, null);
}

test('SQLite preserves omitted fields in staged updates', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-staged-'));
  const path = join(directory, 'destination.db');
  try {
    await exercise(new SqliteDestination(), { path, write_batch_size: 1 }, undefined, async () => {
      const db = new Database(path, { readonly: true });
      try {
        return { columns: db.prepare('PRAGMA table_info(items)').all().map((row) => row.name),
          rows: db.prepare('SELECT * FROM items ORDER BY id').all() };
      } finally { db.close(); }
    });
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('PostgreSQL publishes staged dynamic columns and CDC deletes together', { skip: !process.env.AIRBYTE_TEST_POSTGRES_URL }, async () => {
  const url = new URL(process.env.AIRBYTE_TEST_POSTGRES_URL);
  const config = { host: url.searchParams.get('host') ?? url.hostname, port: Number(url.port || 5432),
    database: decodeURIComponent(url.pathname.slice(1)), username: decodeURIComponent(url.username), ssl_mode: 'disable',
    ...(url.password ? { password: decodeURIComponent(url.password) } : {}), write_batch_size: 1 };
  const schema = 'airbyte_gen_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString: url.toString() });
  try {
    await exercise(new PostgresDestination(), config, schema, async () => ({
      columns: (await admin.query('SELECT column_name FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2',
        [schema, 'items'])).rows.map((row) => row.column_name),
      rows: (await admin.query(`SELECT * FROM "${schema}".items ORDER BY id`)).rows,
    }));
  } finally {
    try { await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`); } finally { await admin.end(); }
  }
});

test('MySQL publishes staged dynamic columns and CDC deletes together', { skip: !process.env.AIRBYTE_TEST_MYSQL_URL }, async () => {
  const url = new URL(process.env.AIRBYTE_TEST_MYSQL_URL);
  const database = 'airbyte_gen_' + randomUUID().replaceAll('-', '');
  const admin = await mysql.createConnection({ host: url.hostname, port: Number(url.port || 3306),
    user: decodeURIComponent(url.username), password: decodeURIComponent(url.password) });
  const config = { host: url.hostname, port: Number(url.port || 3306), username: decodeURIComponent(url.username),
    password: decodeURIComponent(url.password), database, ssl_mode: 'disable', write_batch_size: 1 };
  try {
    await admin.query(`CREATE DATABASE \`${database}\``);
    await exercise(new MysqlDestination(), config, undefined, async () => ({
      columns: (await admin.query('SELECT COLUMN_NAME FROM information_schema.columns WHERE table_schema = ? AND table_name = ?',
        [database, 'items']))[0].map((row) => row.COLUMN_NAME),
      rows: (await admin.query(`SELECT * FROM \`${database}\`.items ORDER BY id`))[0],
    }));
  } finally {
    try { await admin.query(`DROP DATABASE IF EXISTS \`${database}\``); } finally { await admin.end(); }
  }
});

test('MySQL publishes overwrite tables together and preserves earlier targets on failure', {
  skip: !process.env.AIRBYTE_TEST_MYSQL_URL,
}, async () => {
  const url = new URL(process.env.AIRBYTE_TEST_MYSQL_URL);
  const database = 'airbyte_swap_' + randomUUID().replaceAll('-', '');
  const connection = { host: url.hostname, port: Number(url.port || 3306),
    user: decodeURIComponent(url.username), password: decodeURIComponent(url.password) };
  const admin = await mysql.createConnection(connection);
  const config = { host: connection.host, port: connection.port, username: connection.user,
    password: connection.password, database, ssl_mode: 'disable' };
  const destination = new MysqlDestination();
  const catalog = { streams: ['first', 'second', 'third'].map((name) => ({
    stream: { name, json_schema: { type: 'object', properties: { id: { type: 'integer' } } } },
    sync_mode: 'full_refresh', destination_sync_mode: 'overwrite',
  })) };
  async function* messages(fail) {
    for (const { stream } of catalog.streams) {
      yield { type: 'RECORD', record: { stream: stream.name, data: { id: 2 }, emitted_at: 1 } };
    }
    yield { type: 'STATE', state: { type: 'GLOBAL', global: { stream_states: [] } } };
    if (fail) await admin.query(`DROP TABLE \`${database}\`.second`);
  }
  async function write(fail) {
    const states = [];
    for await (const state of destination.write(config, catalog, messages(fail))) states.push(state);
    return states;
  }
  try {
    await admin.query(`CREATE DATABASE \`${database}\``);
    for (const name of ['first', 'second']) {
      await admin.query(`CREATE TABLE \`${database}\`.\`${name}\` (id BIGINT) ENGINE=InnoDB`);
      await admin.query(`INSERT INTO \`${database}\`.\`${name}\` VALUES (1)`);
    }
    await assert.rejects(write(true), /overwrite target changed/u);
    assert.deepEqual((await admin.query(`SELECT id FROM \`${database}\`.first`))[0].map((row) => Number(row.id)), [1]);
    assert.equal((await admin.query('SELECT COUNT(*) AS count FROM information_schema.tables WHERE table_schema = ?', [database]))[0][0].count, 1);
    await admin.query(`CREATE TABLE \`${database}\`.second (id BIGINT) ENGINE=InnoDB`);
    const states = await write(false);
    assert.equal(states.length, 1);
    for (const name of ['first', 'second', 'third']) {
      assert.deepEqual((await admin.query(`SELECT id FROM \`${database}\`.\`${name}\``))[0].map((row) => Number(row.id)), [2]);
    }
    assert.equal((await admin.query('SELECT COUNT(*) AS count FROM information_schema.tables WHERE table_schema = ?', [database]))[0][0].count, 3);
  } finally {
    try { await admin.query(`DROP DATABASE IF EXISTS \`${database}\``); } finally { await admin.end(); }
  }
});
