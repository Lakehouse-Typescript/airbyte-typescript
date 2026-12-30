import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import mysql from 'mysql2/promise';
import { MysqlSource } from '../../dist/connectors/mysql.js';

const connectionString = process.env.AIRBYTE_TEST_MYSQL_CDC_URL;

test('MySQL CDC and snapshots preserve the same typed values', {
  skip: !connectionString, timeout: 60000,
}, async () => {
  const url = new URL(connectionString);
  const database = 'ab_cdc_values_' + randomUUID().replaceAll('-', '');
  const connection = { host: url.hostname, port: Number(url.port || 3306),
    user: decodeURIComponent(url.username), password: decodeURIComponent(url.password) };
  const config = { host: connection.host, port: connection.port, username: connection.user,
    password: connection.password, database, ssl_mode: 'disable', replication_method: 'CDC',
    table_names: ['items'], fetch_size: 1 };
  const admin = await mysql.createConnection(connection);
  const source = new MysqlSource();
  const table = '\x60' + database + '\x60.items';
  async function read(catalog, state) {
    const messages = [];
    for await (const message of source.read(config, catalog, state, AbortSignal.timeout(15000))) messages.push(message);
    return messages;
  }
  const data = (messages) => messages.filter((message) => message.type === 'RECORD').map((message) => {
    const { _ab_cdc_lsn, _ab_cdc_updated_at, _ab_cdc_deleted_at, _ab_cdc_log_file, _ab_cdc_log_pos,
      _ab_cdc_cursor, ...values } = message.record.data;
    return values;
  });
  try {
    await admin.query('CREATE DATABASE \x60' + database + '\x60');
    await admin.query('CREATE TABLE ' + table + ' (id INT PRIMARY KEY, flag TINYINT(1), bit_flag BIT(1),'
      + ' bytes VARBINARY(8), amount DECIMAL(30,8), happened DATETIME(6), payload JSON) ENGINE=InnoDB');
    const values = (id) => `(${id}, 1, b'1', X'00FF', 1234567890123456789012.12345678,
      '2025-02-03 04:05:06.123456', JSON_OBJECT('a', JSON_ARRAY(1, true)))`;
    await admin.query('INSERT INTO ' + table + ' VALUES ' + values(1));
    const [stream] = (await source.discover(config)).streams;
    const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup',
      primary_key: [['id']] }] };
    const snapshot = await read(catalog);
    const checkpoint = snapshot.findLast((message) => message.type === 'STATE').state;
    const [original] = data(snapshot);
    await admin.query('INSERT INTO ' + table + ' VALUES ' + values(2));
    const [inserted] = data(await read(catalog, [checkpoint]));
    assert.deepEqual(inserted, { ...original, id: 2 });
  } finally {
    try { await admin.query('DROP DATABASE IF EXISTS \x60' + database + '\x60'); }
    finally { await admin.end(); }
  }
});
