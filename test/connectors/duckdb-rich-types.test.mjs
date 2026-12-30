import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { DuckDBInstance } from '@duckdb/node-api';
import { DuckDbSource } from '../../dist/connectors/duckdb-source.js';

test('discovers and reads nested DuckDB values without losing precision', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-duckdb-types-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const path = join(directory, 'source.duckdb');
  const db = await DuckDBInstance.create(path);
  const connection = await db.connect();
  try {
    await connection.run("CREATE TABLE items AS SELECT 1::INTEGER AS id, INTERVAL '2 months 3 days 4 microseconds' AS span,"
      + " map(['a','b'], [1, NULL]) AS entries, {'label':'x', 'values':[1,2,NULL]} AS detail,"
      + ' [1,2]::INTEGER[2] AS fixed, 12345678901234567890::HUGEINT AS big, 12.34::DECIMAL(10,2) AS amount,'
      + " DATE '2024-02-29' AS day, TIME '12:34:56' AS time, TIMESTAMP '2024-02-29 12:34:56' AS instant, true AS enabled");
  } finally { connection.closeSync(); db.closeSync(); }
  const source = new DuckDbSource();
  const config = { path };
  const stream = (await source.discover(config)).streams[0];
  const properties = stream.json_schema.properties;
  assert.deepEqual(properties.span, { type: ['object', 'null'], properties: {
    months: { type: 'integer' }, days: { type: 'integer' }, micros: { type: 'string' },
  }, required: ['months', 'days', 'micros'], additionalProperties: false });
  assert.deepEqual(properties.entries.items.properties, {
    key: { type: 'string' }, value: { type: ['integer', 'null'] },
  });
  assert.deepEqual(properties.detail.properties.values, { type: ['array', 'null'], items: { type: ['integer', 'null'] } });
  assert.deepEqual(properties.fixed.items, { type: ['integer', 'null'] });
  assert.deepEqual(properties.big.type, ['string', 'null']);
  assert.deepEqual(properties.amount.type, ['string', 'null']);
  assert.equal(properties.day.format, 'date');
  assert.equal(properties.time.format, 'time');
  assert.equal(properties.instant.format, 'date-time');
  const records = [];
  for await (const message of source.read(config, { streams: [{ stream, sync_mode: 'full_refresh',
    destination_sync_mode: 'append' }] })) if (message.type === 'RECORD') records.push(message.record.data);
  assert.deepEqual(records, [{ id: 1, span: { months: 2, days: 3, micros: '4' },
    entries: [{ key: 'a', value: 1 }, { key: 'b', value: null }],
    detail: { label: 'x', values: [1, 2, null] }, fixed: [1, 2], big: '12345678901234567890',
    amount: '12.34', day: '2024-02-29', time: '12:34:56', instant: '2024-02-29 12:34:56', enabled: true }]);
  await assert.rejects(source.discover({ path, cursor_fields: { 'main.items': 'missing' } }), /not found/u);
  await assert.rejects(source.discover({ path, cursor_fields: { 'main.items': 'detail' } }), /string or numeric/u);
  await assert.rejects(source.discover({ path, table_names: ['main.items', 'items'] }), /more than once/u);
});
