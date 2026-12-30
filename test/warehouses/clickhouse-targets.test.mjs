import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { ClickHouseDestination } from '../../dist/connectors/clickhouse.js';

const config = { host: 'localhost', username: 'default', database: 'default' };
function stream(name, namespace, target) {
  return { stream: { name, ...(namespace === undefined ? {} : { namespace }),
    json_schema: { type: 'object', properties: { id: { type: 'integer' } } } },
    sync_mode: 'full_refresh', destination_sync_mode: 'overwrite',
    ...(target === undefined ? {} : { destination_object_name: target }) };
}
async function* messages() {}
async function consume(source) { for await (const _message of source) {} }

test('ClickHouse rejects duplicate destination tables before connecting or clearing', async () => {
  let connected = false;
  const destination = new ClickHouseDestination({ clientFactory() { connected = true; throw new Error('connected'); } });
  const catalog = { streams: [stream('one', undefined, 'shared'), stream('two', 'default', 'shared')] };
  await assert.rejects(consume(destination.write(config, catalog, messages())), /Multiple streams target ClickHouse table/u);
  await assert.rejects(destination.clear(config, catalog), /Multiple streams target ClickHouse table/u);
  assert.equal(connected, false);
});

test('ClickHouse distinguishes case and dots in database and table names', async () => {
  let connected = false;
  const destination = new ClickHouseDestination({ clientFactory() { connected = true; throw new Error('connected'); } });
  const catalog = { streams: [stream('one', 'a.b', 'c'), stream('two', 'a', 'b.c'), stream('three', 'a', 'B.c')] };
  await assert.rejects(destination.clear(config, catalog), /connected/u);
  assert.equal(connected, true);
});

test('ClickHouse rejects repeated stream descriptors and invalid target names', async () => {
  let connected = false;
  const destination = new ClickHouseDestination({ clientFactory() { connected = true; throw new Error('connected'); } });
  for (const [streams, error] of [
    [[stream('one', undefined, 'a'), stream('one', undefined, 'b')], /repeats stream/u],
    [[stream('one', undefined, '')], /non-empty/u],
    [[stream('one', undefined, 'a' + String.fromCharCode(0))], /null bytes/u],
  ]) {
    await assert.rejects(consume(destination.write(config, { streams }, messages())), error);
    await assert.rejects(destination.clear(config, { streams }), error);
  }
  assert.equal(connected, false);
});

test('ClickHouse preserves existing data when target tables collide', {
  skip: !process.env.AIRBYTE_TEST_CLICKHOUSE_URL,
}, async () => {
  const endpoint = process.env.AIRBYTE_TEST_CLICKHOUSE_URL;
  const database = 'airbyte_targets_' + randomUUID().replaceAll('-', '');
  async function query(sql) {
    const response = await fetch(endpoint, { method: 'POST', body: sql });
    const body = await response.text();
    assert.equal(response.ok, true, body);
    return body.trim();
  }
  const url = new URL(endpoint);
  const settings = { host: url.hostname, port: Number(url.port || 8123), protocol: url.protocol.slice(0, -1),
    username: 'default', database };
  const catalog = { streams: [stream('one', undefined, 'shared'), stream('two', database, 'shared')] };
  const destination = new ClickHouseDestination();
  try {
    await query(`CREATE DATABASE ${database}`);
    await query(`CREATE TABLE ${database}.shared (id Int64) ENGINE = MergeTree ORDER BY id`);
    await query(`INSERT INTO ${database}.shared VALUES (42)`);
    await assert.rejects(consume(destination.write(settings, catalog, messages())), /Multiple streams target/u);
    await assert.rejects(destination.clear(settings, catalog), /Multiple streams target/u);
    assert.equal(await query(`SELECT id FROM ${database}.shared`), '42');
  } finally { await query(`DROP DATABASE IF EXISTS ${database} SYNC`); }
});

test('ClickHouse evolves append tables and clears only selected existing targets', {
  skip: !process.env.AIRBYTE_TEST_CLICKHOUSE_URL,
}, async () => {
  const endpoint = new URL(process.env.AIRBYTE_TEST_CLICKHOUSE_URL);
  const database = 'airbyte_clear_' + randomUUID().replaceAll('-', '');
  const settings = { host: endpoint.hostname, port: Number(endpoint.port || 8123),
    protocol: endpoint.protocol.slice(0, -1), username: 'default', database };
  async function query(sql) {
    const response = await fetch(endpoint, { method: 'POST', body: sql });
    const body = await response.text();
    assert.ok(response.ok, body);
    return body.trim();
  }
  const configured = { stream: { name: 'items', json_schema: { type: 'object', required: ['id'],
    properties: { id: { type: 'integer' }, value: { type: 'string' }, note: { type: 'string' } } } },
  sync_mode: 'incremental', destination_sync_mode: 'append' };
  async function* messages() {
    yield { type: 'RECORD', record: { stream: 'items', emitted_at: 1, data: { id: 2, value: 'new', note: 'added' } } };
  }
  const destination = new ClickHouseDestination();
  try {
    await query(`CREATE DATABASE ${database}`);
    await query(`CREATE TABLE ${database}.items (id Int64, value String) ENGINE = MergeTree ORDER BY id`);
    await query(`CREATE TABLE ${database}.other (id Int64) ENGINE = MergeTree ORDER BY id`);
    await query(`INSERT INTO ${database}.items VALUES (1, 'old')`);
    await query(`INSERT INTO ${database}.other VALUES (9)`);
    for await (const _state of destination.write(settings, { streams: [configured] }, messages())) {}
    assert.equal(await query(`SELECT count() FROM ${database}.items`), '2');
    assert.equal(await query(`SELECT type FROM system.columns WHERE database = '${database}' AND table = 'items' AND name = 'value'`), 'Nullable(String)');
    assert.equal(await query(`SELECT type FROM system.columns WHERE database = '${database}' AND table = 'items' AND name = 'note'`), 'Nullable(String)');
    await destination.clear(settings, { streams: [configured, stream('missing', database)] });
    assert.equal(await query(`SELECT count() FROM ${database}.items`), '0');
    assert.equal(await query(`SELECT count() FROM ${database}.other`), '1');
    assert.equal(await query(`EXISTS TABLE ${database}.missing`), '0');
  } finally { await query(`DROP DATABASE IF EXISTS ${database} SYNC`); }
});
