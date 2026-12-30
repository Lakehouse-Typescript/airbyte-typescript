import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { PostgresSource } from '../../dist/connectors/postgres.js';
import { PostgresTemporalTypes } from '../../dist/connectors/postgres-temporal.js';

test('PostgreSQL temporal text preserves precision, eras, and infinities', () => {
  const types = new PostgresTemporalTypes();
  const date = types.parser(1082);
  const timestamp = types.parser(1114);
  const instant = types.parser(1184);
  assert.equal(date('0001-01-01 BC'), '0000-01-01');
  assert.equal(date('0002-01-01 BC'), '-000001-01-01');
  assert.equal(date('12000-01-01'), '+012000-01-01');
  assert.equal(timestamp('2025-11-02 01:30:00.123456'), '2025-11-02T01:30:00.123456');
  assert.equal(instant('2025-01-01 12:00:00.000001+00'), '2025-01-01T12:00:00.000001Z');
  assert.equal(instant('infinity'), 'infinity');
  assert.equal(date('-infinity'), '-infinity');
  assert.throws(() => instant('2025-01-01 12:00:00+05:30'), /unexpected timestamptz/);
  assert.deepEqual(types.parser(1115)('{{"2025-01-01 12:00:00.123456",NULL},{"2025-01-02 00:00:00",NULL}}'),
    [['2025-01-01T12:00:00.123456', null], ['2025-01-02T00:00:00', null]]);
  assert.equal(types.parser(23), undefined);
});

async function runTemporalSync(connectionString, cdc) {
  const url = new URL(connectionString);
  const suffix = randomUUID().replaceAll('-', '');
  const schema = 'ab_time_' + suffix;
  const slot = 'ab_slot_' + suffix;
  const publication = 'ab_pub_' + suffix;
  const config = {
    host: url.searchParams.get('host') ?? url.hostname, port: Number(url.port || 5432),
    database: decodeURIComponent(url.pathname.slice(1)), username: decodeURIComponent(url.username),
    ssl_mode: 'disable', schemas: [schema], checkpoint_interval: 1,
    ...(url.password ? { password: decodeURIComponent(url.password) } : {}),
    ...(cdc ? { replication_method: { method: 'CDC', replication_slot: slot, publication } }
      : { cursor_fields: { [schema + '.items']: 'local_ts' } }),
  };
  const admin = new pg.Pool({ connectionString });
  const source = new PostgresSource();
  const expected = {
    id: 1, day: '2025-01-01', local_ts: '2025-11-02T01:30:00.123456',
    instant: '2025-01-01T12:00:00.654321Z', days: ['2025-01-01', null],
    locals: ['2025-11-02T01:30:00.123456', null], instants: ['2025-01-01T12:00:00.654321Z', null],
    domain_time: '2025-11-02T01:30:00.123456',
    domain_times: ['2025-11-02T01:30:00.123456', null],
    domain_array: ['2025-11-02T01:30:00.123456', null],
    special_days: ['0000-01-01', '+012000-01-01', 'infinity', '-infinity'],
    special_instants: ['0000-01-01T00:00:00Z', 'infinity'],
  };
  const previousTimezone = process.env.TZ;
  process.env.TZ = 'America/New_York';
  try {
    await admin.query(`CREATE SCHEMA ${schema}`);
    await admin.query(`CREATE DOMAIN ${schema}.local_time AS timestamp(6)`);
    await admin.query(`CREATE DOMAIN ${schema}.local_times AS timestamp[]`);
    await admin.query(`CREATE TABLE ${schema}.items (
      id integer PRIMARY KEY, day date, local_ts timestamp(6), instant timestamptz(6),
      days date[], locals timestamp[], instants timestamptz[], domain_time ${schema}.local_time,
      domain_times ${schema}.local_time[], domain_array ${schema}.local_times,
      special_days date[], special_instants timestamptz[]
    )`);
    await admin.query(`INSERT INTO ${schema}.items VALUES (
      1, '2025-01-01', '2025-11-02 01:30:00.123456', '2025-01-01 17:30:00.654321+05:30',
      ARRAY['2025-01-01'::date, NULL], ARRAY['2025-11-02 01:30:00.123456'::timestamp, NULL],
      ARRAY['2025-01-01 17:30:00.654321+05:30'::timestamptz, NULL], '2025-11-02 01:30:00.123456',
      ARRAY['2025-11-02 01:30:00.123456'::timestamp, NULL], ARRAY['2025-11-02 01:30:00.123456'::timestamp, NULL],
      ARRAY['0001-01-01 BC'::date, '12000-01-01'::date, 'infinity'::date, '-infinity'::date],
      ARRAY['0001-01-01 00:00:00+00 BC'::timestamptz, 'infinity'::timestamptz]
    )`);
    if (cdc) {
      await admin.query(`CREATE PUBLICATION ${publication} FOR TABLE ${schema}.items`);
      await admin.query('SELECT * FROM pg_create_logical_replication_slot($1, $2)', [slot, 'pgoutput']);
    }
    const catalog = { streams: (await source.discover(config)).streams.map((stream) => ({
      stream, sync_mode: cdc ? 'incremental' : 'full_refresh', destination_sync_mode: 'append',
    })) };
    async function read(state, mode, overrides = {}) {
      const messages = [];
      const selected = mode ? { streams: catalog.streams.map((stream) => ({ ...stream, sync_mode: mode })) } : catalog;
      for await (const message of source.read({ ...config, ...overrides }, selected, state ? [state] : undefined, AbortSignal.timeout(60000))) {
        messages.push(message);
      }
      return messages;
    }
    const initial = await read();
    const first = initial.find((message) => message.type === 'RECORD').record.data;
    for (const [key, value] of Object.entries(expected)) assert.deepEqual(first[key], value, key);
    if (!cdc) {
      const incremental = await read(undefined, 'incremental');
      const record = incremental.find((message) => message.type === 'RECORD').record.data;
      for (const [key, value] of Object.entries(expected)) assert.deepEqual(record[key], value, key);
      const checkpoint = incremental.filter((message) => message.type === 'STATE').at(-1).state;
      assert.equal(checkpoint.stream.stream_state.local_ts, '2025-11-02 01:30:00.123456');
      const replay = await read(checkpoint, 'incremental');
      assert.deepEqual(replay.find((message) => message.type === 'RECORD').record.data, record);
      const xmin = await read(undefined, 'incremental', { replication_method: { method: 'Xmin' } });
      const xminRecord = xmin.find((message) => message.type === 'RECORD').record.data;
      for (const [key, value] of Object.entries(expected)) assert.deepEqual(xminRecord[key], value, key);
    }
    if (cdc) {
      const checkpoint = initial.filter((message) => message.type === 'STATE').at(-1).state;
      await admin.query(`UPDATE ${schema}.items SET local_ts = '2025-11-02 01:30:00.123457' WHERE id = 1`);
      const changes = await read(checkpoint);
      const updated = changes.find((message) => message.type === 'RECORD').record.data;
      for (const [key, value] of Object.entries({ ...expected, local_ts: '2025-11-02T01:30:00.123457' })) {
        assert.deepEqual(updated[key], value, key);
      }
    }
  } finally {
    if (previousTimezone === undefined) delete process.env.TZ;
    else process.env.TZ = previousTimezone;
    try {
      if (cdc) {
        await admin.query('SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1 AND NOT active', [slot]);
        await admin.query(`DROP PUBLICATION IF EXISTS ${publication}`);
      }
      await admin.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    } finally {
      await admin.end();
    }
  }
}

test('PostgreSQL full refresh preserves temporal values across time zones', {
  skip: !process.env.AIRBYTE_TEST_POSTGRES_URL, timeout: 90000,
}, async () => runTemporalSync(process.env.AIRBYTE_TEST_POSTGRES_URL, false));

test('PostgreSQL CDC emits the same temporal values for snapshots and changes', {
  skip: !process.env.AIRBYTE_TEST_POSTGRES_CDC_URL, timeout: 90000,
}, async () => runTemporalSync(process.env.AIRBYTE_TEST_POSTGRES_CDC_URL, true));
