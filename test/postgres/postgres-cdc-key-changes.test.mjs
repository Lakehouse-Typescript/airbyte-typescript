import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { PostgresSource } from '../../dist/connectors/postgres.js';

const connectionString = process.env.AIRBYTE_TEST_POSTGRES_CDC_URL;

test('PostgreSQL CDC handles key changes, truncation and unselected tables', {
  skip: !connectionString, timeout: 90000,
}, async () => {
  const url = new URL(connectionString);
  const suffix = randomUUID().replaceAll('-', '');
  const schema = 'ab_changes_' + suffix;
  const slot = 'ab_slot_' + suffix;
  const publication = 'ab_pub_' + suffix;
  const config = { host: url.hostname, port: Number(url.port || 5432), database: decodeURIComponent(url.pathname.slice(1)),
    username: decodeURIComponent(url.username), ssl_mode: 'disable', schemas: [schema], checkpoint_interval: 1,
    ...(url.password ? { password: decodeURIComponent(url.password) } : {}),
    replication_method: { method: 'CDC', replication_slot: slot, publication } };
  const admin = new pg.Pool({ connectionString });
  const source = new PostgresSource();
  async function read(catalog, state) {
    const messages = [];
    for await (const message of source.read(config, catalog, state, AbortSignal.timeout(60000))) messages.push(message);
    return messages;
  }
  try {
    await admin.query('CREATE SCHEMA ' + schema);
    await admin.query('CREATE TABLE ' + schema + '.items (id integer PRIMARY KEY, value text)');
    await admin.query('CREATE TABLE ' + schema + '.ignored (id integer PRIMARY KEY)');
    await admin.query('CREATE TABLE ' + schema + '.lookup (id integer PRIMARY KEY)');
    await admin.query('INSERT INTO ' + schema + ".items VALUES (1, 'first')");
    await admin.query('INSERT INTO ' + schema + '.lookup VALUES (10)');
    await admin.query('CREATE PUBLICATION ' + publication + ' FOR TABLE ' + schema + '.items, ' + schema + '.ignored');
    await admin.query('SELECT * FROM pg_create_logical_replication_slot($1, $2)', [slot, 'pgoutput']);
    const streams = (await source.discover(config)).streams;
    const catalog = { streams: [
      { stream: streams.find((stream) => stream.name === 'items'), sync_mode: 'incremental', destination_sync_mode: 'append_dedup', primary_key: [['id']] },
      { stream: streams.find((stream) => stream.name === 'lookup'), sync_mode: 'full_refresh', destination_sync_mode: 'append' },
    ] };
    const initial = await read(catalog);
    assert.deepEqual(initial.filter((message) => message.type === 'RECORD').map((message) => message.record.stream), ['items', 'lookup']);
    const checkpoint = initial.findLast((message) => message.type === 'STATE').state;
    const partial = structuredClone(checkpoint);
    const itemState = partial.global.stream_states.find((entry) => entry.stream_descriptor.name === 'items');
    itemState.stream_state.snapshot_complete = false;
    const resumed = await read(catalog, [partial]);
    assert.deepEqual(resumed.filter((message) => message.type === 'RECORD').map((message) => message.record.stream), ['items', 'lookup']);
    assert.equal(resumed.findLast((message) => message.type === 'STATE').state.global.stream_states
      .find((entry) => entry.stream_descriptor.name === 'items').stream_state.snapshot_complete, true);
    const writer = await admin.connect();
    try {
      await writer.query('BEGIN');
      await writer.query('UPDATE ' + schema + '.items SET id = 2, value = \'second\' WHERE id = 1');
      await writer.query('INSERT INTO ' + schema + '.ignored VALUES (50)');
      await writer.query('COMMIT');
      await writer.query('TRUNCATE ' + schema + '.items');
      await writer.query('INSERT INTO ' + schema + ".items VALUES (3, 'third')");
    } finally {
      await writer.query('ROLLBACK').catch(() => undefined);
      writer.release();
    }
    const changes = await read(catalog, [checkpoint]);
    const rows = changes.filter((message) => message.type === 'RECORD' && message.record.stream === 'items').map((message) => message.record.data);
    assert.deepEqual(rows.map((row) => [row.id, Boolean(row._ab_cdc_deleted_at), Boolean(row._ab_cdc_truncate)]),
      [[1, true, false], [2, false, false], [undefined, false, true], [3, false, false]]);
    assert.equal(rows[1].value, 'second');
    assert.ok(changes.some((message) => message.type === 'STATE'));
    assert.ok(changes.every((message) => message.type !== 'RECORD' || message.record.stream !== 'ignored'));
  } finally {
    try {
      await admin.query('SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1 AND NOT active', [slot]);
      await admin.query('DROP PUBLICATION IF EXISTS ' + publication);
      await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE');
    } finally {
      await admin.end();
    }
  }
});
