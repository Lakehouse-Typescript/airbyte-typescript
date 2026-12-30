import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { ClickHouseSource } from '../../dist/connectors/clickhouse.js';

test('ClickHouse resolves exact dotted table names and qualified names independently', {
  skip: !process.env.AIRBYTE_TEST_CLICKHOUSE_URL,
}, async () => {
  const endpoint = process.env.AIRBYTE_TEST_CLICKHOUSE_URL;
  const database = 'airbyte_names_' + randomUUID().replaceAll('-', '');
  async function query(sql) {
    const response = await fetch(endpoint, { method: 'POST', body: sql });
    const body = await response.text();
    assert.equal(response.ok, true, body);
  }
  const url = new URL(endpoint);
  const config = { host: url.hostname, port: Number(url.port || 8123), protocol: url.protocol.slice(0, -1),
    username: 'default', database, table_names: ['part.items', database + '.items'],
    cursor_fields: { 'part.items': 'updated', [database + '.items']: 'updated' } };
  const source = new ClickHouseSource();
  try {
    await query(`CREATE DATABASE ${database}`);
    await query(`CREATE TABLE ${database}.` + '`part.items`' + ' (id Int32, updated Int32) ENGINE=MergeTree ORDER BY id');
    await query(`CREATE TABLE ${database}.items (id Int32, updated Int32) ENGINE=MergeTree ORDER BY id`);
    await query(`INSERT INTO ${database}.` + '`part.items`' + ' VALUES (0, 5), (1, 10)');
    await query(`INSERT INTO ${database}.items VALUES (2, 20)`);
    const discovered = await source.discover(config);
    assert.deepEqual(discovered.streams.map((stream) => stream.name), ['part.items', 'items']);
    assert.deepEqual(discovered.streams.map((stream) => stream.default_cursor_field), [['updated'], ['updated']]);
    const catalog = { streams: discovered.streams.map((stream) => ({
      stream, sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: ['updated'],
    })) };
    async function read(state) {
      const records = [], states = [];
      for await (const message of source.read(config, catalog, state)) {
        if (message.type === 'RECORD') records.push([message.record.stream, message.record.data.id]);
        if (message.type === 'STATE') states.push(message.state);
      }
      return { records, states };
    }
    const first = await read();
    assert.deepEqual(first.records, [['part.items', 0], ['part.items', 1], ['items', 2]]);
    await query(`INSERT INTO ${database}.` + '`part.items`' + ' VALUES (3, 11)');
    assert.deepEqual((await read(first.states)).records, [['part.items', 1], ['part.items', 3], ['items', 2]]);
    await assert.rejects(source.discover({ ...config, table_names: ['items', database + '.items'] }), /more than once/u);
    await assert.rejects(source.discover({ ...config, cursor_fields: { items: 'updated', [database + '.items']: 'updated' } }),
      /repeats table/u);
    await query(`CREATE TABLE ${database}.` + '`' + database + '.items`' + ' (id Int32, updated Int32) ENGINE=MergeTree ORDER BY id');
    const exact = await source.discover({ ...config, table_names: [database + '.items'],
      cursor_fields: { [database + '.items']: 'updated' } });
    assert.equal(exact.streams[0].name, database + '.items');
  } finally { await query(`DROP DATABASE IF EXISTS ${database} SYNC`); }
});
