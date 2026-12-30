import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { ClickHouseDestination, ClickHouseSource } from '../../dist/connectors/clickhouse.js';

const endpoint = process.env.AIRBYTE_TEST_CLICKHOUSE_URL;

test('ClickHouse deduplication preserves updates, deletes, and generations', { skip: !endpoint }, async () => {
  const url = new URL(endpoint);
  const database = 'airbyte_dedup_' + randomUUID().replaceAll('-', '');
  const config = { host: url.hostname, port: Number(url.port || 8123), protocol: url.protocol.slice(0, -1),
    username: 'default', database, write_batch_size: 2 };
  const stream = { name: 'items', source_defined_primary_key: [['id']], supported_sync_modes: ['incremental'],
    json_schema: { type: 'object', properties: { id: { type: 'integer' }, value: { type: 'string' },
      detail: { type: ['null', 'string'] } }, required: ['id', 'value'] } };
  const configured = { stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup', generation_id: 1 };
  const destination = new ClickHouseDestination();
  const record = (data, emitted_at = 10) => ({ type: 'RECORD', record: { stream: 'items', emitted_at, data } });
  const state = { type: 'STATE', state: { type: 'STREAM',
    stream: { stream_descriptor: { name: 'items' }, stream_state: { cursor: 1 } } } };
  async function* messages(values, fail = false) {
    yield* values;
    if (fail) throw new Error('fixture failure');
  }
  async function write(settings, values, fail = false) {
    const states = [];
    for await (const item of destination.write(config, { streams: [settings] }, messages(values, fail))) states.push(item);
    return states;
  }
  async function query(sql) {
    const response = await fetch(url, { method: 'POST', body: sql });
    const body = await response.text();
    assert.equal(response.ok, true, body);
    return body;
  }
  async function rows() {
    const body = await query(`SELECT id, value, detail, _airbyte_generation_id FROM ${database}.items FINAL ORDER BY id FORMAT JSONEachRow`);
    return body.trim() ? body.trim().split('\n').map((line) => {
      const row = JSON.parse(line);
      return [Number(row.id), row.value, row.detail, Number(row._airbyte_generation_id)];
    }) : [];
  }
  try {
    const source = new ClickHouseSource();
    assert.equal((await source.check(config)).status, 'FAILED');
    await write({ ...configured, sync_mode: 'full_refresh' }, [
      record({ id: 1, value: 'old', detail: 'one' }),
      record({ id: 2, value: 'old', detail: 'two' }),
      record({ id: 3, value: 'old', detail: 'three' }), state,
    ]);
    assert.deepEqual(await rows(), [[1, 'old', 'one', 1], [2, 'old', 'two', 1], [3, 'old', 'three', 1]]);
    const refresh = { ...configured, generation_id: 2, minimum_generation_id: 2 };
    const changes = [
      record({ id: 1, _ab_cdc_deleted_at: '2025-01-01' }, 1),
      record({ id: 2, value: 'new' }, 1),
      record({ id: 2, detail: null }, 1),
      record({ id: 4, value: 'inserted', detail: 'four' }, 1), state,
    ];
    const observed = [];
    await assert.rejects(async () => {
      for await (const item of destination.write(config, { streams: [refresh] }, messages(changes, true))) observed.push(item);
    }, (error) => error.cause?.message === 'fixture failure');
    assert.deepEqual(observed, []);
    assert.deepEqual(await write(refresh, changes), [state.state]);
    assert.deepEqual(await rows(), [[2, 'new', null, 2], [4, 'inserted', 'four', 2]]);
    await write(refresh, [
      record({ id: 2, _ab_cdc_deleted_at: '2025-01-02' }, 1),
      record({ id: 2, value: 'restored' }, 1), state,
    ]);
    assert.deepEqual(await rows(), [[2, 'restored', null, 2], [4, 'inserted', 'four', 2]]);
    await write(refresh, [
      record({ id: 5, value: 'before truncate' }),
      record({ _ab_cdc_truncate: true }),
      record({ id: 6, value: 'after truncate' }), state,
    ]);
    assert.deepEqual(await rows(), [[6, 'after truncate', null, 2]]);
    await assert.rejects(write(refresh, [record({ value: 'missing key' })]), /primary key/);
    await assert.rejects(write({ ...configured, generation_id: 1, minimum_generation_id: 2 }, []), /minimum_generation_id/);
    await query(`DROP TABLE ${database}.items SYNC`);
    await query(`CREATE TABLE ${database}.items (id Int64, value String, detail Nullable(String), _airbyte_version UInt64)
      ENGINE = ReplacingMergeTree(_airbyte_version) ORDER BY id`);
    await assert.rejects(write(configured, []), /full refresh/);
    await write({ ...configured, sync_mode: 'full_refresh' }, [record({ id: 7, value: 'migrated' }), state]);
    assert.deepEqual(await rows(), [[7, 'migrated', null, 1]]);
    assert.equal((await source.check(config)).status, 'SUCCEEDED');
    const discovered = await source.discover(config);
    const items = discovered.streams.find((entry) => entry.name === 'items');
    assert.ok(items);
    const read = [];
    for await (const message of source.read(config, { streams: [{ stream: items, sync_mode: 'full_refresh' }] })) {
      if (message.type === 'RECORD') read.push(message.record.data.value);
    }
    assert.deepEqual(read, ['migrated']);
  } finally {
    await query(`DROP DATABASE IF EXISTS ${database} SYNC`);
  }
});

test('ClickHouse matches composite keys with date-time values', { skip: !endpoint }, async () => {
  const url = new URL(endpoint);
  const database = 'airbyte_keys_' + randomUUID().replaceAll('-', '');
  const config = { host: url.hostname, port: Number(url.port || 8123), protocol: url.protocol.slice(0, -1),
    username: 'default', database };
  const stream = { name: 'items', source_defined_primary_key: [['tenant id'], ["tick\u0060key,\\name"], ['occurred_at'], ['day'], ['active'], ['ordinal'], ['ratio']],
    supported_sync_modes: ['incremental'], json_schema: { type: 'object', required: ['tenant id', "tick\u0060key,\\name", 'occurred_at', 'day', 'active', 'ordinal', 'ratio', 'value'],
      properties: { 'tenant id': { type: 'string' }, occurred_at: { type: 'string', format: 'date-time' },
        ["tick\u0060key,\\name"]: { type: 'string' },
        day: { type: 'string', format: 'date' }, active: { type: 'boolean' }, ordinal: { type: 'integer' }, ratio: { type: 'number' },
        value: { type: 'string' }, detail: { type: ['string', 'null'] } } } };
  const configured = { stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup' };
  const destination = new ClickHouseDestination();
  const key = { 'tenant id': "a'\\b", occurred_at: '2025-01-01T12:34:56.123Z',
    day: '2025-01-01', active: true, ordinal: 42, ratio: 1.25 };
  key["tick\u0060key,\\name"] = 'quoted';
  async function write(...values) {
    async function* records() {
      for (const data of values) yield { type: 'RECORD', record: { stream: 'items', emitted_at: 1, data } };
    }
    for await (const _ of destination.write(config, { streams: [configured] }, records())) {}
  }
  async function query(sql) {
    const response = await fetch(url, { method: 'POST', body: sql });
    const body = await response.text();
    assert.equal(response.ok, true, body);
    return body;
  }
  try {
    await write({ ...key, value: 'old', detail: 'preserved' });
    await write({ ...key, value: 'new' });
    await write(
      { ...key, occurred_at: '2025-01-01T13:34:56.123+01:00', value: 'latest' },
      { ...key, detail: 'updated' },
    );
    const latest = JSON.parse((await query('SELECT value, detail FROM ' + database + '.items FINAL FORMAT JSONEachRow')).trim());
    assert.deepEqual(latest, { value: 'latest', detail: 'updated' });
    await write({ ...key, ratio: 0.0000001, value: 'small', detail: 'retained' });
    await write({ ...key, ratio: 0.0000001, value: 'small updated' });
    await write(
      { ...key, ratio: 1.2500000001, value: 'rounded key' },
      { ...key, ratio: 1.25, detail: 'same stored key' },
    );
    const row = JSON.parse((await query(`SELECT value, detail FROM ${database}.items FINAL WHERE ratio = 1.25 FORMAT JSONEachRow`)).trim());
    assert.deepEqual(row, { value: 'rounded key', detail: 'same stored key' });
    const small = JSON.parse((await query(`SELECT value, detail FROM ${database}.items FINAL WHERE ratio < 1 FORMAT JSONEachRow`)).trim());
    assert.deepEqual(small, { value: 'small updated', detail: 'retained' });
  } finally {
    await query(`DROP DATABASE IF EXISTS ${database} SYNC`);
  }
});
