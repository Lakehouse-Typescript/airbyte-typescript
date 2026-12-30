import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import test from 'node:test';
import snowflake from 'snowflake-sdk';
import { SnowflakeSource } from '../../dist/connectors/snowflake.js';

const config = { host: 'account.snowflakecomputing.com', role: 'ROLE', warehouse: 'WAREHOUSE',
  database: 'DB', credentials: { auth_type: 'username/password', username: 'user', password: 'password' } };
const catalog = { streams: [{ stream: { name: 'ITEMS', namespace: 'PUBLIC', json_schema: { type: 'object' } },
  sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: ['cursor'] }] };

function mockSnowflake(t) {
  const state = { type: 'NUMBER', precision: 38, scale: 18, maximum: null, queries: [] };
  t.mock.method(snowflake, 'createConnection', () => ({
    connectAsync: async () => {},
    destroy: callback => callback(),
    execute: ({ sqlText, binds, complete }) => {
      state.queries.push({ sqlText, binds });
      let rows = [];
      if (sqlText.includes('INFORMATION_SCHEMA.TABLES')) {
        rows = [{ TABLE_SCHEMA: 'PUBLIC', TABLE_NAME: 'ITEMS', TABLE_TYPE: 'BASE TABLE' }];
      } else if (sqlText.includes('INFORMATION_SCHEMA.COLUMNS')) {
        rows = [{ TABLE_SCHEMA: 'PUBLIC', TABLE_NAME: 'ITEMS', COLUMN_NAME: 'CURSOR', DATA_TYPE: state.type,
          IS_NULLABLE: 'YES', ORDINAL_POSITION: 1, NUMERIC_PRECISION: state.precision, NUMERIC_SCALE: state.scale }];
      } else if (sqlText.includes('SELECT MAX(')) rows = [{ AIRBYTE_MAX_CURSOR: state.maximum }];
      else if (!sqlText.startsWith('SELECT *')) assert.fail('Unexpected query ' + sqlText);
      const statement = { streamRows: () => Readable.from(rows), cancel: callback => callback() };
      queueMicrotask(() => complete(undefined, statement));
      return statement;
    },
  }));
  return state;
}

async function read(previous) {
  const saved = previous === undefined ? undefined : [{ type: 'STREAM', stream: {
    stream_descriptor: { name: 'ITEMS', namespace: 'PUBLIC' }, stream_state: { CURSOR: previous },
  } }];
  let checkpoint;
  for await (const message of new SnowflakeSource().read(config, catalog, saved)) {
    if (message.type === 'STATE') checkpoint = message.state.stream.stream_state;
  }
  return checkpoint;
}

test('Snowflake compares exact numeric cursor boundaries across signs, scales and exponents', async t => {
  const store = mockSnowflake(t);
  for (const [previous, maximum, upper] of [
    ['-12345678901234567891', '-12345678901234567890', '-12345678901234567890'],
    ['-12345678901234567890', '-12345678901234567891', '-12345678901234567890'],
    ['-12345678901234567890', '12345678901234567890', '12345678901234567890'],
    ['12345678901234567890', '-12345678901234567890', '12345678901234567890'],
    ['12345678901234567890e-20', '1234567890123456789e-19', '1234567890123456789e-19'],
    ['12345678901234567891e-20', '12345678901234567890e-20', '12345678901234567891e-20'],
    ['12345678901234567890e-20', '12345678901234567890e-19', '12345678901234567890e-19'],
    ['0', '0', 0],
    ['0', '12345678901234567890', '12345678901234567890'],
  ]) {
    store.maximum = maximum;
    const checkpoint = await read(previous);
    assert.equal(checkpoint.CURSOR, upper, previous + ' vs ' + maximum);
    const query = store.queries.findLast(({ sqlText }) => sqlText.startsWith('SELECT *'));
    assert.match(query.sqlText, /CAST\(\? AS NUMBER\(38, 18\)\)/u);
    assert.deepEqual(query.binds, [String(previous), String(upper)]);
  }
});

test('Snowflake casts each supported cursor type and rejects invalid metadata and saved values', async t => {
  const store = mockSnowflake(t);
  for (const [type, cast] of [['DATE', 'DATE'], ['TIME', 'TIME'], ['TIMESTAMP_NTZ', 'TIMESTAMP_NTZ'],
    ['TIMESTAMPLTZ', 'TIMESTAMP_LTZ'], ['TIMESTAMPTZ', 'TIMESTAMP_TZ'], ['TEXT', 'VARCHAR'], ['DOUBLE', 'FLOAT']]) {
    store.type = type;
    store.maximum = type === 'DOUBLE' ? 2 : '2025-02-01';
    const previous = type === 'DOUBLE' ? 1 : '2025-01-01';
    await read(previous);
    const query = store.queries.findLast(({ sqlText }) => sqlText.startsWith('SELECT *'));
    assert.ok(query.sqlText.includes('CAST(? AS ' + cast + ')'), type);
    assert.deepEqual(query.binds, [previous, store.maximum]);
  }
  store.type = 'VARIANT';
  await assert.rejects(read('x'), /must use a date, time, timestamp, numeric, or string/u);
  store.type = 'NUMBER';
  store.precision = 39;
  await assert.rejects(read('1'), /precision and scale/u);
  store.precision = 38;
  store.maximum = '1';
  await assert.rejects(read({ value: '1' }), /must be a string or number/u);
});
