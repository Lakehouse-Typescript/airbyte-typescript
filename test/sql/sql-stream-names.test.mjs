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
import snowflake from 'snowflake-sdk';
import { BigQuerySource } from '../../dist/connectors/bigquery.js';
import { ClickHouseSource } from '../../dist/connectors/clickhouse.js';
import { DuckDbSource } from '../../dist/connectors/duckdb-source.js';
import { MysqlSource } from '../../dist/connectors/mysql.js';
import { PostgresSource } from '../../dist/connectors/postgres.js';
import { SnowflakeSource } from '../../dist/connectors/snowflake.js';
import { SqliteSource } from '../../dist/connectors/sqlite.js';

const names = ['__proto__', 'constructor', 'toString'];

async function checkNames(source, config) {
  const streams = (await source.discover(config)).streams;
  for (const name of names) {
    const stream = streams.find((entry) => entry.name === name);
    assert.ok(stream, name);
    assert.notEqual(stream.source_defined_cursor, true, name);
    assert.equal(stream.default_cursor_field?.length ?? 0, 0, name);
  }
  const mapped = { ...config, cursor_fields: Object.fromEntries([['__proto__', 'id']]) };
  const configured = (await source.discover(mapped)).streams.find((entry) => entry.name === '__proto__');
  assert.deepEqual(configured.default_cursor_field, ['id']);
}

async function checkSpecialCursor(source, config, insert) {
  const stream = (await source.discover(config)).streams.find((entry) => entry.name === 'items');
  const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append',
    cursor_field: ['__proto__'] }] };
  async function read(state) {
    const messages = [];
    for await (const message of source.read(config, catalog, state ? [state] : undefined)) messages.push(message);
    return messages;
  }
  const first = await read();
  const record = first.find((message) => message.type === 'RECORD').record.data;
  assert.equal(Object.hasOwn(record, '__proto__'), true);
  assert.equal(record.__proto__, 5);
  const state = JSON.parse(JSON.stringify(first.findLast((message) => message.type === 'STATE').state));
  assert.equal(Object.hasOwn(state.stream.stream_state, '__proto__'), true);
  assert.equal(state.stream.stream_state.__proto__, 5);
  await insert();
  const resumed = await read(state);
  assert.deepEqual(resumed.filter((message) => message.type === 'RECORD').map((message) => message.record.data.id), [1, 2]);
  assert.equal(resumed.findLast((message) => message.type === 'STATE').state.stream.stream_state.__proto__, 6);
}

test('SQLite treats inherited object names as table names', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-sql-names-'));
  const path = join(directory, 'source.db');
  const db = new Database(path);
  try {
    for (const name of names) db.exec('CREATE TABLE "' + name + '" (id INTEGER PRIMARY KEY)');
    await checkNames(new SqliteSource(), { path });
  } finally {
    db.close();
    await rm(directory, { recursive: true, force: true });
  }
});

for (const engine of ['SQLite', 'DuckDB']) {
  test(engine + ' preserves special column names in records and cursor checkpoints', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airbyte-sql-columns-'));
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
      await execute('CREATE TABLE items (id INTEGER, "__proto__" INTEGER, "constructor" VARCHAR);'
        + " INSERT INTO items VALUES (1, 5, 'first')");
      const source = engine === 'SQLite' ? new SqliteSource() : new DuckDbSource();
      const config = { path, cursor_fields: { items: '__proto__' } };
      const stream = (await source.discover(config)).streams[0];
      const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
      async function read(state) {
        const messages = [];
        for await (const message of source.read(config, catalog, state ? [state] : undefined)) messages.push(message);
        return messages;
      }
      const first = await read();
      const record = first.find((message) => message.type === 'RECORD').record.data;
      assert.equal(Object.hasOwn(record, '__proto__'), true);
      assert.equal(record.__proto__, 5);
      assert.equal(record.constructor, 'first');
      const state = JSON.parse(JSON.stringify(first.at(-1).state));
      assert.equal(Object.hasOwn(state.stream.stream_state, '__proto__'), true);
      assert.equal(state.stream.stream_state.__proto__, 5);
      await execute("INSERT INTO items VALUES (2, 6, 'second')");
      const resumed = await read(state);
      assert.deepEqual(resumed.filter((message) => message.type === 'RECORD').map((message) => message.record.data.id), [1, 2]);
      assert.equal(resumed.at(-1).state.stream.stream_state.__proto__, 6);
    } finally { await rm(directory, { recursive: true, force: true }); }
  });
}

test('BigQuery treats inherited object names as table names', async (t) => {
  t.mock.method(BigQuery.prototype, 'dataset', () => ({
    id: 'dataset',
    getTables: async () => [names.map((id) => ({ id, getMetadata: async () => [
      { schema: { fields: [{ name: 'id', type: 'INTEGER' }] } },
    ] }))],
  }));
  await checkNames(new BigQuerySource(), { project_id: 'project', dataset_id: 'dataset' });
});

test('Snowflake treats inherited object names as table names', async (t) => {
  t.mock.method(snowflake, 'createConnection', () => ({
    connectAsync: async () => {},
    destroy: (callback) => callback(),
    execute: ({ sqlText, complete }) => {
      let rows;
      if (sqlText.includes('INFORMATION_SCHEMA.TABLES')) {
        rows = names.map((name) => ({ TABLE_SCHEMA: 'PUBLIC', TABLE_NAME: name, TABLE_TYPE: 'BASE TABLE' }));
      } else if (sqlText.includes('INFORMATION_SCHEMA.COLUMNS')) {
        rows = names.map((name) => ({ TABLE_SCHEMA: 'PUBLIC', TABLE_NAME: name, COLUMN_NAME: 'id',
          DATA_TYPE: 'NUMBER', IS_NULLABLE: 'NO', ORDINAL_POSITION: '1', NUMERIC_PRECISION: '38', NUMERIC_SCALE: '0' }));
      } else if (sqlText.includes('INFORMATION_SCHEMA.TABLE_CONSTRAINTS')) rows = [];
      else throw new Error('Unexpected query: ' + sqlText);
      const statement = { streamRows: () => Readable.from(rows), cancel: (callback) => callback() };
      queueMicrotask(() => complete(undefined, statement));
      return statement;
    },
  }));
  await checkNames(new SnowflakeSource(), { host: 'account.snowflakecomputing.com', role: 'ROLE',
    warehouse: 'WAREHOUSE', database: 'DB', check_privileges: false,
    credentials: { auth_type: 'username/password', username: 'user', password: 'password' } });
});

test('MySQL treats inherited object names as table names', {
  skip: !process.env.AIRBYTE_TEST_MYSQL_CDC_URL,
}, async () => {
  const url = new URL(process.env.AIRBYTE_TEST_MYSQL_CDC_URL);
  const database = 'ab_names_' + randomUUID().replaceAll('-', '');
  const connection = await mysql.createConnection(url.href);
  try {
    await connection.query('CREATE DATABASE `' + database + '`');
    for (const name of names) await connection.query('CREATE TABLE `' + database + '`.`' + name + '` (id INT PRIMARY KEY)');
    const config = { host: url.hostname, port: Number(url.port || 3306), username: decodeURIComponent(url.username),
      password: decodeURIComponent(url.password), database, ssl_mode: 'disable' };
    await checkNames(new MysqlSource(), config);
    await connection.query('CREATE TABLE `' + database + '`.items (id INT PRIMARY KEY, `__proto__` INT)');
    await connection.query('INSERT INTO `' + database + '`.items VALUES (1, 5)');
    await checkSpecialCursor(new MysqlSource(), { ...config, cursor_fields: { items: '__proto__' } },
      () => connection.query('INSERT INTO `' + database + '`.items VALUES (2, 6)'));
    const cdc = { ...config, replication_method: 'CDC' };
    const source = new MysqlSource();
    const stream = (await source.discover(cdc)).streams.find((entry) => entry.name === 'items');
    assert.deepEqual(stream.supported_sync_modes, ['incremental']);
  } finally {
    try { await connection.query('DROP DATABASE IF EXISTS `' + database + '`'); } finally { await connection.end(); }
  }
});

test('ClickHouse treats inherited object names as table names', {
  skip: !process.env.AIRBYTE_TEST_CLICKHOUSE_URL,
}, async () => {
  const url = new URL(process.env.AIRBYTE_TEST_CLICKHOUSE_URL);
  const database = 'ab_names_' + randomUUID().replaceAll('-', '');
  async function query(sql) {
    const response = await fetch(url, { method: 'POST', body: sql });
    assert.ok(response.ok, await response.text());
  }
  try {
    await query('CREATE DATABASE ' + database);
    for (const name of names) await query('CREATE TABLE ' + database + '.`' + name + '` (id Int32) ENGINE = MergeTree ORDER BY id');
    const config = { host: url.hostname, port: Number(url.port || 8123),
      protocol: url.protocol.slice(0, -1), username: 'default', database };
    await checkNames(new ClickHouseSource(), config);
    await query('CREATE TABLE ' + database + '.items (id Int32, `__proto__` Int32) ENGINE = MergeTree ORDER BY id');
    await query('INSERT INTO ' + database + '.items VALUES (1, 5)');
    await checkSpecialCursor(new ClickHouseSource(), { ...config, cursor_fields: { items: '__proto__' } },
      () => query('INSERT INTO ' + database + '.items VALUES (2, 6)'));
  } finally { await query('DROP DATABASE IF EXISTS ' + database + ' SYNC'); }
});

test('PostgreSQL preserves special cursor column names', {
  skip: !process.env.AIRBYTE_TEST_POSTGRES_URL,
}, async () => {
  const url = new URL(process.env.AIRBYTE_TEST_POSTGRES_URL);
  const schema = 'ab_names_' + randomUUID().replaceAll('-', '');
  const pool = new pg.Pool({ connectionString: url.href });
  try {
    await pool.query('CREATE SCHEMA ' + schema);
    await pool.query('CREATE TABLE ' + schema + '.items (id INTEGER, "__proto__" INTEGER)');
    await pool.query('INSERT INTO ' + schema + '.items VALUES (1, 5)');
    const config = { host: url.hostname, port: Number(url.port || 5432), database: url.pathname.slice(1),
      username: decodeURIComponent(url.username), ssl_mode: 'disable', schemas: [schema],
      ...(url.password ? { password: decodeURIComponent(url.password) } : {}),
      cursor_fields: { [schema + '.items']: '__proto__' } };
    await checkSpecialCursor(new PostgresSource(), config,
      () => pool.query('INSERT INTO ' + schema + '.items VALUES (2, 6)'));
  } finally {
    try { await pool.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE'); } finally { await pool.end(); }
  }
});
