import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import mysql from 'mysql2/promise';
import { MysqlDestination } from '../../dist/connectors/mysql.js';

const connectionString = process.env.AIRBYTE_TEST_MYSQL_URL;

test('MySQL rejects invalid destination keys and generations before creating tables', {
  skip: !connectionString, timeout: 45000,
}, async () => {
  const url = new URL(connectionString);
  const database = 'ab_keys_' + randomUUID().replaceAll('-', '');
  const connection = { host: url.hostname, port: Number(url.port || 3306), user: decodeURIComponent(url.username),
    ...(url.password ? { password: decodeURIComponent(url.password) } : {}) };
  const config = { host: connection.host, port: connection.port, username: connection.user,
    ...(connection.password ? { password: connection.password } : {}), database, ssl_mode: 'disable' };
  const admin = await mysql.createConnection(connection);
  const destination = new MysqlDestination();
  const configured = (extra = {}, id = { type: 'integer' }) => ({
    stream: { name: 'items', json_schema: { type: 'object', properties: { id } }, source_defined_primary_key: [['id']] },
    sync_mode: 'incremental', destination_sync_mode: 'append_dedup', ...extra,
  });
  async function write(...streams) {
    async function* messages() {}
    for await (const _ of destination.write(config, { streams }, messages())) {}
  }
  try {
    await admin.query('CREATE DATABASE `' + database + '`');
    for (const [stream, expected] of [
      [configured({ destination_sync_mode: 'invalid' }), /does not support/u],
      [configured({ primary_key: [['id', 'nested']] }), /top-level/u],
      [configured({ primary_key: [['missing']] }), /not present/u],
      [configured({ primary_key: [['id'], ['id']] }), /more than once/u],
      [configured({}, { type: ['integer', 'null'] }), /must not be nullable/u],
      [configured({}, { type: 'string', contentEncoding: 'base64' }), /cannot use binary/u],
      [configured({}, { type: 'object' }), /must use scalar/u],
      [configured({}, { type: 'string' }), /maximum length/u],
      [configured({}, { type: 'string', maxLength: 769 }), /maximum length/u],
      [configured({ generation_id: 1, minimum_generation_id: 2 }), /cannot exceed generation_id/u],
    ]) await assert.rejects(write(stream), expected);
    const reserved = configured();
    reserved.stream.json_schema.properties._airbyte_generation_id = { type: 'integer' };
    await assert.rejects(write(reserved), /reserved column/u);
    const noKey = configured();
    delete noKey.stream.source_defined_primary_key;
    await assert.rejects(write(noKey), /requires a primary key/u);
    const [tables] = await admin.query('SHOW TABLES FROM `' + database + '`');
    assert.deepEqual(tables, []);
    await assert.rejects(write(configured(), configured()), /Multiple streams target/u);
  } finally {
    try { await admin.query('DROP DATABASE IF EXISTS `' + database + '`'); } finally { await admin.end(); }
  }
});
