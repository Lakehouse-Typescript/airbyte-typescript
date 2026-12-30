import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { PostgresSource } from '../../dist/connectors/postgres.js';

const connectionString = process.env.AIRBYTE_TEST_POSTGRES_CDC_URL;

test('PostgreSQL CDC restarts a snapshot when its publication changes', {
  skip: !connectionString, timeout: 60000,
}, async () => {
  const url = new URL(connectionString);
  const suffix = randomUUID().replaceAll('-', '');
  const schema = 'ab_pubchange_' + suffix;
  const slot = 'ab_slot_' + suffix;
  const publication = 'ab_pub_' + suffix;
  const config = { host: url.hostname, port: Number(url.port || 5432), database: decodeURIComponent(url.pathname.slice(1)),
    username: decodeURIComponent(url.username), ssl_mode: 'disable', schemas: [schema],
    ...(url.password ? { password: decodeURIComponent(url.password) } : {}),
    replication_method: { method: 'CDC', replication_slot: slot, publication } };
  const admin = new pg.Pool({ connectionString, max: 1 });
  const source = new PostgresSource();
  try {
    await admin.query("SET lock_timeout = '3s'");
    await admin.query(`CREATE SCHEMA ${schema}`);
    await admin.query(`CREATE TABLE ${schema}.items (id integer PRIMARY KEY)`);
    await admin.query(`INSERT INTO ${schema}.items VALUES (1)`);
    await admin.query(`CREATE PUBLICATION ${publication} FOR TABLE ${schema}.items`);
    await admin.query('SELECT * FROM pg_create_logical_replication_slot($1, $2)', [slot, 'pgoutput']);
    const stream = (await source.discover(config)).streams[0];
    const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup',
      primary_key: [['id']] }] };
    const received = [];
    await assert.rejects(async () => {
      for await (const message of source.read(config, catalog, undefined, AbortSignal.timeout(45000))) {
        received.push(message);
        if (message.type === 'RECORD') await admin.query(`ALTER PUBLICATION ${publication} DROP TABLE ${schema}.items`);
      }
    }, /publication no longer includes/u);
    assert.deepEqual(received.map((message) => message.type), ['RECORD']);

    await admin.query(`ALTER PUBLICATION ${publication} ADD TABLE ${schema}.items`);
    const resumed = [];
    for await (const message of source.read(config, catalog, undefined, AbortSignal.timeout(45000))) resumed.push(message);
    assert.deepEqual(resumed.filter((message) => message.type === 'RECORD').map((message) => message.record.data.id), [1]);
    assert.ok(resumed.some((message) => message.type === 'STATE'));
  } finally {
    try {
      await admin.query('SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1 AND NOT active', [slot]);
      await admin.query(`DROP PUBLICATION IF EXISTS ${publication}`);
      await admin.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    } finally { await admin.end(); }
  }
});
