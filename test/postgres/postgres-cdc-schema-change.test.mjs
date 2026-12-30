import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { PostgresSource } from '../../dist/connectors/postgres.js';

const connectionString = process.env.AIRBYTE_TEST_POSTGRES_CDC_URL;

test('PostgreSQL CDC stops on a changed table layout and resumes after rediscovery', {
  skip: !connectionString, timeout: 60000,
}, async () => {
  const url = new URL(connectionString);
  const suffix = randomUUID().replaceAll('-', '');
  const schema = 'ab_schema_' + suffix;
  const slot = 'ab_slot_' + suffix;
  const publication = 'ab_pub_' + suffix;
  const config = { host: url.hostname, port: Number(url.port || 5432), database: decodeURIComponent(url.pathname.slice(1)),
    username: decodeURIComponent(url.username), ssl_mode: 'disable', schemas: [schema], checkpoint_interval: 1,
    ...(url.password ? { password: decodeURIComponent(url.password) } : {}),
    replication_method: { method: 'CDC', replication_slot: slot, publication } };
  const admin = new pg.Pool({ connectionString });
  const source = new PostgresSource();
  async function catalog() {
    const stream = (await source.discover(config)).streams.find((entry) => entry.name === 'items');
    return { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup', primary_key: [['id']] }] };
  }
  try {
    await admin.query(`CREATE SCHEMA ${schema}`);
    await admin.query(`CREATE TABLE ${schema}.items (id integer PRIMARY KEY, value text)`);
    await admin.query(`INSERT INTO ${schema}.items VALUES (1, 'before')`);
    await admin.query(`CREATE PUBLICATION ${publication} FOR TABLE ${schema}.items`);
    await admin.query('SELECT * FROM pg_create_logical_replication_slot($1, $2)', [slot, 'pgoutput']);
    let checkpoint;
    const initial = [];
    await assert.rejects(async () => {
      for await (const message of source.read(config, await catalog(), undefined, AbortSignal.timeout(45000))) {
        initial.push(message);
        if (message.type === 'STATE' && checkpoint === undefined) {
          checkpoint = message.state;
          await admin.query(`ALTER TABLE ${schema}.items ADD COLUMN detail text`);
          await admin.query(`INSERT INTO ${schema}.items VALUES (2, 'after', 'new column')`);
        }
      }
    }, /table schema changed during CDC.*refresh the source schema/iu);
    assert.ok(checkpoint);
    assert.deepEqual(initial.filter((message) => message.type === 'RECORD').map((message) => message.record.data.id), [1]);

    const resumed = [];
    for await (const message of source.read(config, await catalog(), [checkpoint], AbortSignal.timeout(45000))) resumed.push(message);
    const records = resumed.filter((message) => message.type === 'RECORD');
    assert.equal(records.length, 1);
    assert.equal(records[0].record.data.id, 2);
    assert.equal(records[0].record.data.detail, 'new column');
    assert.ok(resumed.some((message) => message.type === 'STATE'));
  } finally {
    try {
      await admin.query('SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1 AND NOT active', [slot]);
      await admin.query(`DROP PUBLICATION IF EXISTS ${publication}`);
      await admin.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    } finally { await admin.end(); }
  }
});
