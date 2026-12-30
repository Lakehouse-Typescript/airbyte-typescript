import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { PostgresSource } from '../../dist/connectors/postgres.js';

const connectionString = process.env.AIRBYTE_TEST_POSTGRES_CDC_URL;

test('PostgreSQL CDC rejects invalid, future and incompatible slot positions', {
  skip: !connectionString, timeout: 45000,
}, async () => {
  const url = new URL(connectionString);
  const suffix = randomUUID().replaceAll('-', '');
  const schema = 'ab_position_' + suffix;
  const slot = 'ab_slot_' + suffix;
  const otherSlot = 'ab_other_' + suffix;
  const publication = 'ab_pub_' + suffix;
  const database = decodeURIComponent(url.pathname.slice(1));
  const config = { host: url.hostname, port: Number(url.port || 5432), database,
    username: decodeURIComponent(url.username), ssl_mode: 'disable', schemas: [schema],
    ...(url.password ? { password: decodeURIComponent(url.password) } : {}),
    replication_method: { method: 'CDC', replication_slot: slot, publication } };
  const admin = new pg.Pool({ connectionString });
  const source = new PostgresSource();
  try {
    await admin.query(`CREATE SCHEMA ${schema}`);
    await admin.query(`CREATE TABLE ${schema}.items (id integer PRIMARY KEY)`);
    await admin.query(`CREATE PUBLICATION ${publication} FOR TABLE ${schema}.items`);
    await admin.query('SELECT * FROM pg_create_logical_replication_slot($1, $2)', [slot, 'pgoutput']);
    await admin.query('SELECT * FROM pg_create_logical_replication_slot($1, $2)', [otherSlot, 'test_decoding']);
    const invalidSlot = await source.check({ ...config, replication_method: { ...config.replication_method, replication_slot: otherSlot } });
    assert.equal(invalidSlot.status, 'FAILED');
    assert.match(invalidSlot.message, /logical pgoutput slot/u);
    const stream = (await source.discover(config)).streams.find((entry) => entry.name === 'items');
    const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup', primary_key: [['id']] }] };
    for (const [lsn, expected] of [
      ['invalid', /invalid LSN/u], ['FFFFFFFF/FFFFFFFF', /ahead of the server WAL position/u],
      ['0/0', /slot has advanced beyond the saved position/u],
    ]) {
      const state = { type: 'GLOBAL', global: { shared_state: { connector: 'postgres_cdc', version: 1,
        snapshot_complete: true, database, replication_slot: slot, publication, lsn }, stream_states: [] } };
      await assert.rejects(async () => {
        for await (const message of source.read(config, catalog, [state], AbortSignal.timeout(15000))) {
          assert.fail(`Unexpected ${message.type} before validating the position`);
        }
      }, expected);
    }
  } finally {
    try {
      await admin.query('SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = ANY($1) AND NOT active', [[slot, otherSlot]]);
      await admin.query(`DROP PUBLICATION IF EXISTS ${publication}`);
      await admin.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    } finally { await admin.end(); }
  }
});
