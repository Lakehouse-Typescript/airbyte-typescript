import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { ClickHouseSource } from '../../dist/connectors/clickhouse.js';

const cases = [
  {
    type: 'Decimal(38, 18)',
    values: [
      '12345678901234567890.123456789012345677',
      '12345678901234567890.123456789012345678',
      '12345678901234567890.123456789012345679',
    ],
  },
  {
    type: "DateTime('UTC')",
    values: ['2026-12-15 10:00:00', '2026-12-15 10:00:01', '2026-12-15 10:00:02'],
  },
  {
    type: "DateTime64(6, 'Europe/Berlin')",
    values: ['2026-12-15 10:00:00.123456', '2026-12-15 10:00:00.123457', '2026-12-15 10:00:00.123458'],
  },
];

for (const { type, values } of cases) {
  test('ClickHouse preserves ' + type + ' cursor boundaries', {
    skip: !process.env.AIRBYTE_TEST_CLICKHOUSE_URL,
  }, async () => {
    const url = new URL(process.env.AIRBYTE_TEST_CLICKHOUSE_URL);
    const database = 'ab_cursor_' + randomUUID().replaceAll('-', '');
    const config = { host: url.hostname, port: Number(url.port || 8123), protocol: url.protocol.slice(0, -1),
      username: 'default', database, cursor_fields: { items: 'cursor_value' }, checkpoint_interval: 1 };
    async function query(sql) {
      const response = await fetch(url, { method: 'POST', body: sql });
      const body = await response.text();
      assert.ok(response.ok, body);
    }
    try {
      await query('CREATE DATABASE ' + database);
      await query('CREATE TABLE ' + database + '.items (id Int32, cursor_value ' + type + ') ENGINE = MergeTree ORDER BY id');
      async function insert(id, value) {
        await query('INSERT INTO ' + database + ".items VALUES (" + id + ", '" + value + "')");
      }
      await insert(1, values[0]);
      await insert(2, values[1]);
      const source = new ClickHouseSource();
      const catalog = { streams: (await source.discover(config)).streams.map((stream) => ({
        stream, sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: ['cursor_value'],
      })) };
      async function read(state) {
        const records = [];
        let checkpoint;
        for await (const message of source.read(config, catalog, state ? [state] : undefined)) {
          if (message.type === 'RECORD') records.push(message.record.data);
          if (message.type === 'STATE') checkpoint = message.state;
        }
        return { records, checkpoint };
      }
      const first = await read();
      assert.equal(first.checkpoint.stream.stream_state.cursor_value, values[1]);
      assert.equal(first.records[1].cursor_value, values[1]);
      await insert(3, values[1]);
      await insert(4, values[2]);
      const second = await read(first.checkpoint);
      assert.deepEqual(second.records.map((row) => row.id).sort(), [2, 3, 4]);
      assert.equal(second.checkpoint.stream.stream_state.cursor_value, values[2]);
    } finally { await query('DROP DATABASE IF EXISTS ' + database + ' SYNC'); }
  });
}
