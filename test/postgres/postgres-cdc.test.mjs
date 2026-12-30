import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { PostgresSource } from '../../dist/connectors/postgres.js';

const connectionString = process.env.AIRBYTE_TEST_POSTGRES_CDC_URL;

test('PostgreSQL CDC replays unacknowledged changes and rejects an advanced slot', {
  skip: !connectionString, timeout: 90000,
}, async () => {
  const url = new URL(connectionString);
  const suffix = randomUUID().replaceAll('-', '');
  const schema = 'ab_cdc_' + suffix;
  const slot = 'ab_slot_' + suffix;
  const publication = 'ab_pub_' + suffix;
  const config = { host: url.searchParams.get('host') ?? url.hostname, port: Number(url.port || 5432),
    database: decodeURIComponent(url.pathname.slice(1)), username: decodeURIComponent(url.username), ssl_mode: 'disable',
    ...(url.password ? { password: decodeURIComponent(url.password) } : {}), schemas: [schema], checkpoint_interval: 1,
    replication_method: { method: 'CDC', replication_slot: slot, publication } };
  const admin = new pg.Pool({ connectionString });
  const source = new PostgresSource();
  async function read(catalog, state, onMessage) {
    const messages = [];
    for await (const message of source.read(config, catalog, state, AbortSignal.timeout(75000))) {
      messages.push(message);
      await onMessage?.(message);
    }
    const slotStatus = await admin.query('SELECT active FROM pg_replication_slots WHERE slot_name = $1', [slot]);
    assert.equal(slotStatus.rows[0]?.active, false, 'CDC reader must release its slot before returning');
    return messages;
  }
  try {
    await admin.query(`CREATE SCHEMA ${schema}`);
    await admin.query(`CREATE TABLE ${schema}.items (id integer PRIMARY KEY, value text)`);
    await admin.query(`INSERT INTO ${schema}.items VALUES (1, 'first')`);
    await admin.query(`CREATE PUBLICATION ${publication} FOR TABLE ${schema}.items`);
    await admin.query('SELECT * FROM pg_create_logical_replication_slot($1, $2)', [slot, 'pgoutput']);
    const discovered = await source.discover(config);
    const catalog = { streams: discovered.streams.map((stream) => ({ stream, sync_mode: 'incremental',
      destination_sync_mode: 'append_dedup', primary_key: [['id']] })) };
    let unexpectedMessages = 0;
    for (const state of [
      { type: 'STREAM', stream: { stream_descriptor: { name: 'items', namespace: schema }, stream_state: { offset: 1 } } },
      { type: 'GLOBAL', global: { shared_state: { connector: 'another_source' }, stream_states: [] } },
    ]) {
      await assert.rejects(read(catalog, [state], () => { unexpectedMessages += 1; }), /Reset the source state/u);
    }
    assert.equal(unexpectedMessages, 0);
    const writer = await admin.connect();
    let initial;
    try {
      await writer.query('BEGIN');
      await writer.query(`INSERT INTO ${schema}.items VALUES (3, 'concurrent')`);
      let committed = false;
      initial = await read(catalog, undefined, async (message) => {
        if (message.type === 'RECORD' && !committed) {
          await writer.query('COMMIT');
          committed = true;
        }
      });
      assert.equal(committed, true);
    } finally {
      await writer.query('ROLLBACK').catch(() => undefined);
      writer.release();
    }
    const initialRecords = initial.filter((message) => message.type === 'RECORD');
    assert.deepEqual(initialRecords.map((message) => message.record.data.id), [1, 3]);
    assert.ok(initial.findIndex((message) => message.type === 'STATE')
      < initial.findIndex((message) => message.type === 'RECORD' && message.record.data.id === 3));
    const checkpoint = initial.filter((message) => message.type === 'STATE').at(-1).state;
    await admin.query(`INSERT INTO ${schema}.items VALUES (2, 'second')`);
    const changes = await read(catalog, [checkpoint]);
    assert.deepEqual(changes.filter((message) => message.type === 'RECORD').map((message) => message.record.data.id), [2]);
    const confirmed = await admin.query('SELECT confirmed_flush_lsn <= $2::pg_lsn AS safe FROM pg_replication_slots WHERE slot_name = $1',
      [slot, checkpoint.global.shared_state.lsn]);
    assert.equal(confirmed.rows[0].safe, true);
    const replay = await read(catalog, [checkpoint]);
    assert.deepEqual(replay.filter((message) => message.type === 'RECORD').map((message) => message.record.data.id), [2]);
    const afterInsert = changes.filter((message) => message.type === 'STATE').at(-1).state;
    await admin.query(`UPDATE ${schema}.items SET value = 'updated' WHERE id = 2`);
    await admin.query(`DELETE FROM ${schema}.items WHERE id = 1`);
    const mutations = await read(catalog, [afterInsert]);
    const records = mutations.filter((message) => message.type === 'RECORD').map((message) => message.record.data);
    assert.equal(records.length, 2);
    assert.equal(records[0].id, 2);
    assert.equal(records[0].value, 'updated');
    assert.equal(records[0]._ab_cdc_deleted_at, null);
    assert.equal(records[1].id, 1);
    assert.equal(typeof records[1]._ab_cdc_deleted_at, 'string');
    const afterMutations = mutations.filter((message) => message.type === 'STATE').at(-1).state;
    const idle = await read(catalog, [afterMutations]);
    assert.equal(idle.filter((message) => message.type === 'RECORD').length, 0);
    assert.ok(idle.some((message) => message.type === 'STATE'));
    await admin.query('SELECT * FROM pg_replication_slot_advance($1, pg_current_wal_flush_lsn())', [slot]);
    await assert.rejects(read(catalog, [checkpoint]), /slot has advanced beyond the saved position/u);
  } finally {
    try {
      await admin.query('SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1 AND NOT active', [slot]);
      await admin.query(`DROP PUBLICATION IF EXISTS ${publication}`);
      await admin.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    } finally { await admin.end(); }
  }
});
