import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import mysql from 'mysql2/promise';
import { MysqlSource } from '../../dist/connectors/mysql.js';

const connectionString = process.env.AIRBYTE_TEST_MYSQL_CDC_URL;

test('validates CDC checkpoints and reports missing MySQL privileges', {
  skip: !connectionString, timeout: 60000,
}, async () => {
  const url = new URL(connectionString);
  const database = 'ab_recovery_' + randomUUID().replaceAll('-', '');
  const username = 'ab_' + randomUUID().replaceAll('-', '').slice(0, 20);
  const password = randomUUID();
  const connection = { host: url.hostname, port: Number(url.port || 3306),
    user: decodeURIComponent(url.username), password: decodeURIComponent(url.password) };
  const config = { host: connection.host, port: connection.port, username: connection.user,
    password: connection.password, database, ssl_mode: 'disable', replication_method: 'CDC', table_names: ['items'] };
  const limited = { ...config, username, password };
  const admin = await mysql.createConnection(connection);
  const source = new MysqlSource();
  async function read(catalog, state, settings = config) {
    const messages = [];
    for await (const message of source.read(settings, catalog, state, AbortSignal.timeout(12000))) messages.push(message);
    return messages;
  }
  try {
    await admin.query('CREATE DATABASE `' + database + '`');
    await admin.query('CREATE TABLE `' + database + '`.items (id INT PRIMARY KEY, name TEXT) ENGINE=InnoDB');
    await admin.query('INSERT INTO `' + database + "`.items VALUES (1, 'first')");
    await admin.query("CREATE USER ?@'127.0.0.1' IDENTIFIED WITH mysql_native_password BY ?", [username, password]);
    await admin.query("GRANT SELECT ON `" + database + "`.* TO ?@'127.0.0.1'", [username]);
    const stream = (await source.discover(config)).streams[0];
    const catalog = { streams: [{ stream, sync_mode: 'incremental',
      destination_sync_mode: 'append_dedup', primary_key: [['id']] }] };
    const denied = await source.check(limited);
    assert.equal(denied.status, 'FAILED');
    assert.match(denied.message, /REPLICATION CLIENT/u);
    await admin.query("GRANT REPLICATION CLIENT, REPLICATION SLAVE ON *.* TO ?@'127.0.0.1'", [username]);
    assert.equal((await source.check(limited)).status, 'SUCCEEDED');
    await assert.rejects(read(catalog, undefined, limited), /RELOAD and SELECT/u);
    await assert.rejects(read(catalog, undefined, { ...config, fetch_size: 0 }), /fetch_size/u);
    const initial = await read(catalog);
    const state = initial.findLast((message) => message.type === 'STATE').state;
    for (const [change, error] of [
      [{ binlog_file: '' }, /does not match/u],
      [{ binlog_position: 3 }, /does not match/u],
      [{ binlog_file: 'expired.000001' }, /has expired/u],
      [{ binlog_position: Number.MAX_SAFE_INTEGER }, /ahead of the server/u],
    ]) {
      const altered = structuredClone(state);
      Object.assign(altered.global.shared_state, change);
      await assert.rejects(read(catalog, [altered]), error);
    }
    await admin.query('INSERT INTO `' + database + "`.items VALUES (2, 'second')");
    await assert.rejects(read(catalog, [state], { ...config, cdc_server_id: 0 }), /cdc_server_id/u);
    const resumed = await read(catalog, [state]);
    assert.deepEqual(resumed.filter((message) => message.type === 'RECORD').map((message) => message.record.data.id), [2]);
  } finally {
    try {
      await admin.query("DROP USER IF EXISTS ?@'127.0.0.1'", [username]);
      await admin.query('DROP DATABASE IF EXISTS `' + database + '`');
    } finally { await admin.end(); }
  }
});
