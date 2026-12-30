import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { PostgresSource } from '../../dist/connectors/postgres.js';

test('PostgreSQL Xmin checkpoints replay transactions that commit out of order', {
  skip: !process.env.AIRBYTE_TEST_POSTGRES_URL, timeout: 30000,
}, async () => {
  const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;
  const url = new URL(connectionString);
  const schema = 'ab_xmin_' + randomUUID().replaceAll('-', '');
  const config = { host: url.hostname, port: Number(url.port || 5432), database: url.pathname.slice(1),
    username: decodeURIComponent(url.username), ...(url.password ? { password: decodeURIComponent(url.password) } : {}),
    ssl_mode: 'disable', schemas: [schema], replication_method: { method: 'Xmin' }, checkpoint_interval: 1 };
  const admin = new pg.Pool({ connectionString });
  const writer = await admin.connect();
  const source = new PostgresSource();
  try {
    await admin.query('CREATE SCHEMA ' + schema);
    await admin.query('CREATE TABLE ' + schema + '.items (id integer PRIMARY KEY)');
    await writer.query('BEGIN');
    const xid = BigInt((await writer.query('SELECT txid_current()::text AS xid')).rows[0].xid);
    await admin.query('INSERT INTO ' + schema + '.items VALUES (1)');
    const stream = (await source.discover(config)).streams[0];
    const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
    async function read(state) {
      const messages = [];
      for await (const message of source.read(config, catalog, state ? [state] : undefined, AbortSignal.timeout(10000))) {
        messages.push(message);
      }
      return { ids: messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data.id),
        states: messages.filter((message) => message.type === 'STATE').map((message) => message.state) };
    }
    const initial = await read();
    assert.deepEqual(initial.ids, [1]);
    await writer.query('INSERT INTO ' + schema + '.items VALUES (2)');
    await admin.query('INSERT INTO ' + schema + '.items VALUES (3)');
    const whileOpen = await read(initial.states.at(-1));
    // Other sessions can keep the database-wide xmin behind the initial row.
    // Such rows may be replayed until those transactions finish.
    assert.deepEqual(whileOpen.ids.filter((id) => id !== 1), [3]);
    assert.ok(whileOpen.states.length > 0);
    for (const state of whileOpen.states) assert.ok(BigInt(state.stream.stream_state.xmin) <= xid);
    await writer.query('COMMIT');
    const replay = await read(whileOpen.states.at(-1));
    assert.deepEqual(replay.ids.filter((id) => id !== 1).sort(), [2, 3]);
  } finally {
    await writer.query('ROLLBACK').catch(() => {});
    writer.release();
    try { await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE'); }
    finally { await admin.end(); }
  }
});
