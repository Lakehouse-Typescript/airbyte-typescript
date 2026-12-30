import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable } from 'node:stream';
import test from 'node:test';
import { BigQuery } from '@google-cloud/bigquery';
import { DuckDBInstance } from '@duckdb/node-api';
import Database from 'better-sqlite3';
import mysql from 'mysql2/promise';
import pg from 'pg';
import { BigQuerySource } from '../../dist/connectors/bigquery.js';
import { ClickHouseSource } from '../../dist/connectors/clickhouse.js';
import { DuckDbSource } from '../../dist/connectors/duckdb-source.js';
import { MysqlSource } from '../../dist/connectors/mysql.js';
import { PostgresSource } from '../../dist/connectors/postgres.js';
import { SqliteSource } from '../../dist/connectors/sqlite.js';

async function checkCursor(source, config, execute, repair) {
  const catalog = { streams: (await source.discover(config)).streams.filter((stream) => stream.name === 'items')
    .map((stream) => ({ stream, sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: ['cursor_value'] })) };
  assert.equal(catalog.streams.length, 1);
  async function read(state) {
    const records = [];
    let checkpoint;
    for await (const message of source.read(config, catalog, state ? [state] : undefined)) {
      if (message.type === 'RECORD') records.push(message.record.data.id);
      if (message.type === 'STATE') checkpoint = message.state;
    }
    return { records, checkpoint };
  }
  const first = await read();
  assert.deepEqual(first.records.sort(), [1, 2]);
  await execute('INSERT INTO items VALUES (3, 10), (4, NULL)');
  await assert.rejects(read(first.checkpoint), /cursor.*non-null|cursor.*non.null/iu);
  await assert.rejects(read(first.checkpoint), /cursor.*non-null|cursor.*non.null/iu);
  await (repair ?? (() => execute('UPDATE items SET cursor_value = 11 WHERE id = 4')))();
  assert.deepEqual((await read(first.checkpoint)).records.sort(), [2, 3, 4]);
}

for (const engine of ['SQLite', 'DuckDB']) {
  test(engine + ' validates NULL cursors on resume and replays the boundary', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airbyte-cursor-'));
    const path = join(directory, 'source.db');
    async function execute(sql) {
      if (engine === 'SQLite') {
        const db = new Database(path);
        try { db.exec(sql); } finally { db.close(); }
      } else {
        const db = await DuckDBInstance.create(path);
        const connection = await db.connect();
        try { await connection.run(sql); } finally { connection.closeSync(); db.closeSync(); }
      }
    }
    try {
      await execute('CREATE TABLE items (id INTEGER, cursor_value INTEGER); INSERT INTO items VALUES (1, 5), (2, 10)');
      await checkCursor(engine === 'SQLite' ? new SqliteSource() : new DuckDbSource(),
        { path, cursor_fields: { items: 'cursor_value' } }, execute);
    } finally { await rm(directory, { recursive: true, force: true }); }
  });
}

test('PostgreSQL validates NULL cursors on resume and replays the boundary', {
  skip: !process.env.AIRBYTE_TEST_POSTGRES_URL,
}, async () => {
  const url = new URL(process.env.AIRBYTE_TEST_POSTGRES_URL);
  const schema = 'ab_cursor_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString: url.href });
  const config = { host: url.hostname, port: Number(url.port || 5432), database: url.pathname.slice(1),
    username: decodeURIComponent(url.username), ssl_mode: 'disable', schemas: [schema],
    ...(url.password ? { password: decodeURIComponent(url.password) } : {}),
    cursor_fields: { [schema + '.items']: 'cursor_value' }, checkpoint_interval: 1 };
  const execute = (sql) => admin.query(sql.replaceAll('items', schema + '.items'));
  try {
    await admin.query('CREATE SCHEMA ' + schema);
    await execute('CREATE TABLE items (id INTEGER, cursor_value INTEGER)');
    await execute('INSERT INTO items VALUES (1, 5), (2, 10)');
    await checkCursor(new PostgresSource(), config, execute);
  } finally {
    try { await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE'); } finally { await admin.end(); }
  }
});

test('PostgreSQL rejects non-finite incremental cursors before saving or resuming them', {
  skip: !process.env.AIRBYTE_TEST_POSTGRES_URL,
}, async () => {
  const url = new URL(process.env.AIRBYTE_TEST_POSTGRES_URL);
  const schema = 'ab_cursor_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString: url.href });
  const cases = [
    ['numeric', 'numeric', '5', 'NaN'],
    ['float', 'double precision', '5', 'Infinity'],
    ['negative_float', 'real', '5', '-Infinity'],
    ['day', 'date', '2025-01-01', 'infinity'],
    ['local_time', 'timestamp without time zone', '2025-01-01 00:00:00', 'infinity'],
    ['instant', 'timestamp with time zone', '2025-01-01 00:00:00+00', '-infinity'],
  ];
  const config = { host: url.hostname, port: Number(url.port || 5432), database: url.pathname.slice(1),
    username: decodeURIComponent(url.username), ssl_mode: 'disable', schemas: [schema],
    cursor_fields: Object.fromEntries([...cases.map(([name]) => [schema + '.' + name, 'cursor_value']),
      [schema + '.text_cursor', 'cursor_value']]),
    ...(url.password ? { password: decodeURIComponent(url.password) } : {}) };
  const source = new PostgresSource();
  try {
    await admin.query('CREATE SCHEMA ' + schema);
    for (const [name, type, finite, special] of cases) {
      await admin.query(`CREATE TABLE ${schema}.${name} (id integer, cursor_value ${type})`);
      await admin.query(`INSERT INTO ${schema}.${name} VALUES (1, $1), (2, $2)`, [finite, special]);
    }
    await admin.query(`CREATE TABLE ${schema}.text_cursor (id integer, cursor_value text)`);
    await admin.query(`INSERT INTO ${schema}.text_cursor VALUES (1, 'NaN'), (2, 'infinity')`);
    const streams = (await source.discover(config)).streams;
    function catalog(name) {
      return { streams: [{ stream: streams.find((stream) => stream.name === name), sync_mode: 'incremental',
        destination_sync_mode: 'append', cursor_field: ['cursor_value'] }] };
    }
    async function read(name, state, messages = []) {
      for await (const message of source.read(config, catalog(name), state ? [state] : undefined)) messages.push(message);
      return messages;
    }
    for (const [name, , , special] of cases) {
      const messages = [];
      await assert.rejects(read(name, undefined, messages), /cursor.*NaN or infinity.*reset/iu, name);
      assert.equal(messages.some((message) => message.type === 'STATE'), false, name);
      const checkpoint = { type: 'STREAM', stream: { stream_descriptor: { name, namespace: schema },
        stream_state: { cursor_value: special } } };
      await admin.query(`DELETE FROM ${schema}.${name} WHERE id = 2`);
      await assert.rejects(read(name, checkpoint), /cursor.*NaN or infinity.*reset/iu, name);
      assert.equal((await read(name)).filter((message) => message.type === 'RECORD').length, 1);
    }
    const text = await read('text_cursor');
    assert.equal(text.filter((message) => message.type === 'RECORD').length, 2);
    assert.equal(text.at(-1).state.stream.stream_state.cursor_value, 'infinity');
  } finally {
    try { await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE'); } finally { await admin.end(); }
  }
});

test('MySQL validates NULL cursors on resume and replays the boundary', {
  skip: !process.env.AIRBYTE_TEST_MYSQL_CDC_URL,
}, async () => {
  const url = new URL(process.env.AIRBYTE_TEST_MYSQL_CDC_URL);
  const database = 'ab_cursor_' + randomUUID().replaceAll('-', '');
  const connection = { host: url.hostname, port: Number(url.port || 3306),
    user: decodeURIComponent(url.username), password: decodeURIComponent(url.password) };
  const admin = await mysql.createConnection(connection);
  const config = { host: connection.host, port: connection.port, username: connection.user,
    password: connection.password, database, ssl_mode: 'disable', cursor_fields: { items: 'cursor_value' },
    checkpoint_interval: 1 };
  const execute = (sql) => admin.query(sql.replaceAll('items', '\x60' + database + '\x60.items'));
  try {
    await admin.query('CREATE DATABASE \x60' + database + '\x60');
    await execute('CREATE TABLE items (id INTEGER, cursor_value INTEGER)');
    await execute('INSERT INTO items VALUES (1, 5), (2, 10)');
    await checkCursor(new MysqlSource(), config, execute);
  } finally {
    try { await admin.query('DROP DATABASE IF EXISTS \x60' + database + '\x60'); } finally { await admin.end(); }
  }
});

test('ClickHouse validates nullable cursors on resume and replays the boundary', {
  skip: !process.env.AIRBYTE_TEST_CLICKHOUSE_URL,
}, async () => {
  const url = new URL(process.env.AIRBYTE_TEST_CLICKHOUSE_URL);
  const database = 'ab_cursor_' + randomUUID().replaceAll('-', '');
  const config = { host: url.hostname, port: Number(url.port || 8123), protocol: url.protocol.slice(0, -1),
    username: 'default', database, cursor_fields: { items: 'cursor_value' }, checkpoint_interval: 1 };
  async function query(sql) {
    const response = await fetch(url, { method: 'POST', body: sql });
    const body = await response.text();
    assert.ok(response.ok, body);
  }
  const execute = (sql) => query(sql.replaceAll('items', database + '.items'));
  try {
    await query('CREATE DATABASE ' + database);
    await execute('CREATE TABLE items (id Int32, cursor_value Nullable(Int32)) ENGINE = MergeTree ORDER BY id');
    await execute('INSERT INTO items VALUES (1, 5), (2, 10)');
    await checkCursor(new ClickHouseSource(), config, execute,
      () => execute('ALTER TABLE items UPDATE cursor_value = 11 WHERE id = 4 SETTINGS mutations_sync = 1'));
  } finally { await query('DROP DATABASE IF EXISTS ' + database + ' SYNC'); }
});

test('BigQuery includes equal and NULL cursors in resumed queries', async (t) => {
  const queries = [];
  let rows = [{ id: 1, cursor_value: 5 }, { id: 2, cursor_value: 10 }];
  t.mock.method(BigQuery.prototype, 'dataset', () => ({
    getMetadata: async () => [{}],
    table: () => ({ getMetadata: async () => [{ schema: { fields: [
      { name: 'id', type: 'INTEGER' }, { name: 'cursor_value', type: 'INTEGER' },
    ] } }] }),
  }));
  t.mock.method(BigQuery.prototype, 'createQueryJob', async (options) => {
    queries.push(options);
    const bound = options.params?.airbyte_cursor;
    if (bound !== undefined) {
      assert.match(options.query, />= CAST\(@airbyte_cursor AS INT64\) OR .* IS NULL/u);
    }
    const selected = rows.filter((row) => bound === undefined || row.cursor_value === null || row.cursor_value >= bound);
    return [{ getQueryResultsStream: () => Readable.from(selected) }];
  });
  const source = new BigQuerySource();
  const config = { project_id: 'project', dataset_id: 'dataset', cursor_fields: { items: 'cursor_value' } };
  const catalog = { streams: [{ stream: { name: 'items', namespace: 'dataset' }, sync_mode: 'incremental' }] };
  async function read(state) {
    const records = [];
    let checkpoint;
    for await (const message of source.read(config, catalog, state ? [state] : undefined)) {
      if (message.type === 'RECORD') records.push(message.record.data.id);
      if (message.type === 'STATE') checkpoint = message.state;
    }
    return { records, checkpoint };
  }
  const first = await read();
  rows = [...rows, { id: 3, cursor_value: 10 }, { id: 4, cursor_value: null }];
  await assert.rejects(read(first.checkpoint), /cursor.*non-null/iu);
  rows[3].cursor_value = 11;
  assert.deepEqual((await read(first.checkpoint)).records, [2, 3, 4]);
  assert.equal(queries.length, 3);
});
