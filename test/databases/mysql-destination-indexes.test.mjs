import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import mysql from 'mysql2/promise';
import { MysqlDestination } from '../../dist/connectors/mysql.js';

const connectionString = process.env.AIRBYTE_TEST_MYSQL_URL;

test('MySQL validates existing deduplication indexes and evolves destination columns', {
  skip: !connectionString, timeout: 45000,
}, async () => {
  const url = new URL(connectionString);
  const database = 'ab_indexes_' + randomUUID().replaceAll('-', '');
  const connection = { host: url.hostname, port: Number(url.port || 3306), user: decodeURIComponent(url.username),
    ...(url.password ? { password: decodeURIComponent(url.password) } : {}) };
  const config = { host: connection.host, port: connection.port, username: connection.user,
    ...(connection.password ? { password: connection.password } : {}), database, ssl_mode: 'disable' };
  const admin = await mysql.createConnection(connection);
  const destination = new MysqlDestination();
  const table = (name) => '\x60' + database + '\x60.\x60' + name + '\x60';
  function catalog(name, extra = {}) {
    return { streams: [{ stream: { name, source_defined_primary_key: [['id']], json_schema: {
      type: 'object', properties: { id: { type: 'integer' }, value: { type: 'string' }, ...extra },
    } }, sync_mode: 'incremental', destination_sync_mode: 'append_dedup' }] };
  }
  async function write(name, rows, extra) {
    async function* messages() {
      for (const data of rows) yield { type: 'RECORD', record: { stream: name, data, emitted_at: 1 } };
    }
    for await (const _ of destination.write(config, catalog(name, extra), messages())) {}
  }
  try {
    await admin.query('CREATE DATABASE \x60' + database + '\x60');
    await admin.query('CREATE TABLE ' + table('conflict') + ' (id BIGINT, value TEXT, UNIQUE KEY custom_value (value(40)))');
    await admin.query('INSERT INTO ' + table('conflict') + " VALUES (1, 'original')");
    await assert.rejects(write('conflict', [{ id: 1, value: 'changed' }]), /unique index custom_value/u);
    assert.deepEqual((await admin.query('SELECT id, value FROM ' + table('conflict')))[0], [{ id: 1, value: 'original' }]);

    await admin.query('CREATE TABLE ' + table('items') + ' (id BIGINT, value TEXT, UNIQUE KEY airbyte_pk_old (value(40)))');
    await admin.query('INSERT INTO ' + table('items') + " VALUES (1, 'original')");
    await write('items', [{ id: 1, value: 'updated', added: 'new' }, { id: 2, value: 'second', added: 'two' }],
      { added: { type: 'string' } });
    const [rows] = await admin.query('SELECT id, value, added FROM ' + table('items') + ' ORDER BY id');
    assert.deepEqual(rows.map((row) => [Number(row.id), row.value, row.added]), [[1, 'updated', 'new'], [2, 'second', 'two']]);
    const [indexes] = await admin.query('SELECT INDEX_NAME AS name, COLUMN_NAME AS column_name FROM information_schema.STATISTICS'
      + ' WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?', [database, 'items']);
    assert.equal(indexes.some((index) => index.name === 'airbyte_pk_old'), false);
    assert.ok(indexes.some((index) => index.column_name === 'id'));

    await admin.query('CREATE TABLE ' + table('duplicates') + ' (id BIGINT, value TEXT)');
    await admin.query('INSERT INTO ' + table('duplicates') + " VALUES (1, 'a'), (1, 'b')");
    await assert.rejects(write('duplicates', []), /duplicate primary keys/u);
    await admin.query('CREATE TABLE ' + table('null_key') + ' (id BIGINT, value TEXT)');
    await admin.query('INSERT INTO ' + table('null_key') + " VALUES (NULL, 'a')");
    await assert.rejects(write('null_key', []), /null primary key/u);
  } finally {
    try { await admin.query('DROP DATABASE IF EXISTS \x60' + database + '\x60'); } finally { await admin.end(); }
  }
});
