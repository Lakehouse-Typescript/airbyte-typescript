import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import mysql from 'mysql2/promise';
import { MysqlSource } from '../../dist/connectors/mysql.js';

const connectionString = process.env.AIRBYTE_TEST_MYSQL_CDC_URL;

test('MySQL CDC validates table layouts and stops on untracked schema changes', {
  skip: !connectionString, timeout: 60000,
}, async () => {
  const url = new URL(connectionString);
  const database = 'ab_layout_' + randomUUID().replaceAll('-', '');
  const connection = { host: url.hostname, port: Number(url.port || 3306),
    user: decodeURIComponent(url.username), password: decodeURIComponent(url.password) };
  const config = { host: connection.host, port: connection.port, username: connection.user, password: connection.password,
    database, ssl_mode: 'disable', replication_method: 'CDC', table_names: ['items'] };
  const admin = await mysql.createConnection(connection);
  const source = new MysqlSource();
  async function read(stream, state, extra = []) {
    const messages = [];
    const streams = [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup', primary_key: [['id']] }, ...extra];
    for await (const message of source.read(config, { streams }, state, AbortSignal.timeout(20000))) messages.push(message);
    return messages;
  }
  try {
    await admin.query('CREATE DATABASE `' + database + '`');
    const table = (name) => '`' + database + '`.`' + name + '`';
    for (const [name, definition] of [
      ['items', '(id INT PRIMARY KEY, value TEXT) ENGINE=InnoDB'],
      ['keyless', '(value TEXT) ENGINE=InnoDB'],
      ['legacy', '(id INT PRIMARY KEY) ENGINE=MyISAM'],
      ['reserved', '(id INT PRIMARY KEY, _ab_cdc_log_file TEXT) ENGINE=InnoDB'],
      ['lookup', '(id INT PRIMARY KEY) ENGINE=InnoDB'],
    ]) await admin.query('CREATE TABLE ' + table(name) + ' ' + definition);
    await admin.query('CREATE VIEW ' + table('view_items') + ' AS SELECT * FROM ' + table('items'));
    await admin.query('INSERT INTO ' + table('items') + " VALUES (1, 'first')");
    await admin.query('INSERT INTO ' + table('lookup') + ' VALUES (10)');
    const stream = (await source.discover(config)).streams[0];
    for (const [changed, expected] of [
      [{ namespace: 'elsewhere' }, /configured database/u], [{ name: 'missing' }, /not available/u],
      [{ name: 'keyless' }, /requires a primary key/u], [{ name: 'legacy' }, /require InnoDB/u],
      [{ name: 'view_items' }, /require base tables/u], [{ name: 'reserved' }, /reserved CDC column/u],
    ]) await assert.rejects(read({ ...stream, ...changed }), expected);
    const missingMetadata = structuredClone(stream);
    delete missingMetadata.json_schema.properties._ab_cdc_log_file;
    await assert.rejects(read(missingMetadata), /Rediscover MySQL streams/u);
    const missingKey = structuredClone(stream);
    delete missingKey.json_schema.properties.id;
    await assert.rejects(read(missingKey), /primary key id is not present/u);
    const lookup = { stream: { name: 'lookup', namespace: database, json_schema: { type: 'object' } },
      sync_mode: 'full_refresh', destination_sync_mode: 'append' };
    const initial = await read(stream, undefined, [lookup]);
    assert.deepEqual(initial.filter((message) => message.type === 'RECORD').map((message) => message.record.stream), ['items', 'lookup']);
    const checkpoint = initial.findLast((message) => message.type === 'STATE').state;
    await admin.query('CREATE TABLE ' + table('new_table') + ' (id INT PRIMARY KEY)');
    await assert.rejects(read(stream, [checkpoint], [lookup]), /schema changed during CDC/u);
  } finally {
    try { await admin.query('DROP DATABASE IF EXISTS `' + database + '`'); } finally { await admin.end(); }
  }
});
