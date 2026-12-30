import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { createServer } from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import mysql from 'mysql2/promise';
import { MysqlDestination, MysqlSource } from '../../dist/connectors/mysql.js';

test('cancels a MySQL connection during startup', async () => {
  const controller = new AbortController();
  const reason = new Error('Cancelled during startup');
  const server = createServer((socket) => {
    socket.on('error', () => {});
    controller.abort(reason);
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  try {
    const config = { host: '127.0.0.1', port: server.address().port, database: 'test', username: 'test', ssl_mode: 'disable' };
    await assert.rejects(new MysqlSource().check(config, controller.signal), (error) => error === reason);
  } finally { await new Promise((resolve) => server.close(resolve)); }
});

const connectionString = process.env.AIRBYTE_TEST_MYSQL_URL;
for (const mode of ['read', 'write']) {
  test('cancels a blocked MySQL ' + mode, { skip: !connectionString, timeout: 20000 }, async () => {
    const url = new URL(connectionString);
    const database = 'ab_cancel_' + randomUUID().replaceAll('-', '');
    const connection = { host: url.hostname, port: Number(url.port || 3306), user: decodeURIComponent(url.username),
      ...(url.password ? { password: decodeURIComponent(url.password) } : {}) };
    const config = { host: connection.host, port: connection.port, username: connection.user,
      ...(connection.password ? { password: connection.password } : {}), database, ssl_mode: 'disable', write_batch_size: 1 };
    const admin = await mysql.createConnection(connection);
    const lock = await mysql.createConnection(connection);
    let pending, iterator;
    try {
      await admin.query('CREATE DATABASE `' + database + '`');
      await admin.query('CREATE TABLE `' + database + '`.items (id INTEGER)');
      await lock.query('LOCK TABLES `' + database + '`.items WRITE');
      const controller = new AbortController();
      const reason = new Error('Cancelled while waiting for a table');
      const stream = { name: 'items', json_schema: { type: 'object', properties: { id: { type: 'integer' } } } };
      const catalog = { streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
      async function* messages() {
        yield { type: 'RECORD', record: { stream: 'items', data: { id: 1 }, emitted_at: 1 } };
      }
      iterator = mode === 'read' ? new MysqlSource().read(config, catalog, undefined, controller.signal)
        : new MysqlDestination().write(config, catalog, messages(), undefined, controller.signal);
      pending = iterator.next();
      void pending.catch(() => {});
      const deadline = Date.now() + 8000;
      let waiting = false;
      while (Date.now() < deadline && !waiting) {
        const [processes] = await admin.query('SHOW FULL PROCESSLIST');
        waiting = processes.some((process) => process.db === database && /lock/iu.test(process.State ?? ''));
        if (!waiting) await delay(25);
      }
      assert.equal(waiting, true, 'connector query reached the table lock');
      controller.abort(reason);
      const outcome = await Promise.race([
        pending.then(() => ({ status: 'resolved' }), (error) => ({ status: 'rejected', error })),
        delay(1500, { status: 'timeout' }, { ref: false }),
      ]);
      assert.equal(outcome.status, 'rejected');
      assert.equal(outcome.error, reason);
    } finally {
      await lock.query('UNLOCK TABLES').catch(() => {});
      await pending?.catch(() => {});
      await iterator?.return?.().catch(() => {});
      await lock.end();
      try { await admin.query('DROP DATABASE IF EXISTS `' + database + '`'); } finally { await admin.end(); }
    }
  });
}

test('removes MySQL overwrite staging tables after cancellation', { skip: !connectionString }, async () => {
  const url = new URL(connectionString);
  const database = 'ab_cancel_stage_' + randomUUID().replaceAll('-', '');
  const connection = { host: url.hostname, port: Number(url.port || 3306), user: decodeURIComponent(url.username),
    ...(url.password ? { password: decodeURIComponent(url.password) } : {}) };
  const config = { host: connection.host, port: connection.port, username: connection.user,
    ...(connection.password ? { password: connection.password } : {}), database, ssl_mode: 'disable', write_batch_size: 1 };
  const admin = await mysql.createConnection(connection);
  const controller = new AbortController();
  const reason = new Error('Cancelled during overwrite');
  const catalog = { streams: [{ stream: { name: 'items', json_schema: { type: 'object',
    properties: { id: { type: 'integer' } } } }, sync_mode: 'full_refresh', destination_sync_mode: 'overwrite' }] };
  async function* messages() {
    yield { type: 'RECORD', record: { stream: 'items', data: { id: 1 }, emitted_at: 1 } };
    controller.abort(reason);
    yield { type: 'STATE', state: { type: 'GLOBAL', global: { stream_states: [] } } };
  }
  try {
    await admin.query('CREATE DATABASE `' + database + '`');
    await admin.query('CREATE TABLE `' + database + '`.items (id INTEGER)');
    await admin.query('INSERT INTO `' + database + '`.items VALUES (0)');
    await assert.rejects(async () => {
      for await (const _ of new MysqlDestination().write(config, catalog, messages(), undefined, controller.signal)) {}
    }, (error) => error === reason);
    const [tables] = await admin.query('SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = ?', [database]);
    assert.deepEqual(tables.map((row) => row.TABLE_NAME), ['items']);
    const [rows] = await admin.query('SELECT id FROM `' + database + '`.items');
    assert.deepEqual(rows.map((row) => row.id), [0]);
  } finally {
    try { await admin.query('DROP DATABASE IF EXISTS `' + database + '`'); } finally { await admin.end(); }
  }
});
