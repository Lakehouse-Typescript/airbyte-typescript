import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import test from 'node:test';
import snowflake from 'snowflake-sdk';
import { SnowflakeSource } from '../../dist/connectors/snowflake.js';

const config = {
  host: 'account.snowflakecomputing.com', role: 'ROLE', warehouse: 'WAREHOUSE', database: 'DB',
  credentials: { auth_type: 'username/password', username: 'user', password: 'password' },
};
const catalog = { streams: [{
  stream: { name: 'ITEMS', namespace: 'PUBLIC', json_schema: { type: 'object', properties: {
    ID: { type: 'string' }, CURSOR: { type: ['number', 'string', 'null'] },
  } } },
  sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: ['CURSOR'],
}] };

function decimalUnits(value) {
  const [whole, fraction = ''] = String(value).split('.');
  return BigInt(whole + fraction.padEnd(18, '0'));
}

function mockSnowflake(t, metadata, rows) {
  const queries = [];
  t.mock.method(snowflake, 'createConnection', () => ({
    connectAsync: async () => {},
    destroy: (callback) => callback(),
    execute: ({ sqlText, binds, complete }) => {
      queries.push({ sqlText, binds });
      let result;
      if (sqlText.includes('INFORMATION_SCHEMA.TABLES')) {
        result = [{ TABLE_SCHEMA: 'PUBLIC', TABLE_NAME: 'ITEMS', TABLE_TYPE: 'BASE TABLE' }];
      } else if (sqlText.includes('INFORMATION_SCHEMA.COLUMNS')) {
        result = [
          { TABLE_SCHEMA: 'PUBLIC', TABLE_NAME: 'ITEMS', COLUMN_NAME: 'ID', DATA_TYPE: 'VARCHAR',
            IS_NULLABLE: 'NO', ORDINAL_POSITION: '1' },
          { TABLE_SCHEMA: 'PUBLIC', TABLE_NAME: 'ITEMS', COLUMN_NAME: 'CURSOR', DATA_TYPE: 'NUMBER',
            IS_NULLABLE: 'YES', ORDINAL_POSITION: '2', ...metadata },
        ];
      } else if (sqlText.includes('SELECT MAX(')) {
        const values = rows.map((row) => row.CURSOR).filter((value) => value !== null);
        result = [{ AIRBYTE_MAX_CURSOR: values.reduce((max, value) => decimalUnits(value) > decimalUnits(max) ? value : max, values[0]) ?? null }];
      } else if (sqlText.startsWith('SELECT *')) {
        if (binds) {
          assert.match(sqlText, /CAST\(\? AS NUMBER\(38, 18\)\)/u);
          result = rows.filter((row) => row.CURSOR === null
            || decimalUnits(row.CURSOR) >= decimalUnits(binds[0]) && decimalUnits(row.CURSOR) <= decimalUnits(binds[1]));
        } else if (sqlText.includes('WHERE')) {
          assert.match(sqlText, /WHERE "CURSOR" IS NULL/u);
          result = rows.filter((row) => row.CURSOR === null);
        } else result = [...rows];
      } else throw new Error('Unexpected query: ' + sqlText);
      const statement = { streamRows: () => Readable.from(result), cancel: (callback) => callback() };
      queueMicrotask(() => complete(undefined, statement));
      return statement;
    },
  }));
  return queries;
}

async function read(state) {
  const records = [];
  let checkpoint;
  for await (const message of new SnowflakeSource().read(config, catalog, state ? [state] : undefined)) {
    if (message.type === 'RECORD') records.push(message.record.data.ID);
    if (message.type === 'STATE') checkpoint = message.state;
  }
  return { records, checkpoint };
}

test('Snowflake preserves the scale of fixed-point cursor boundaries', async (t) => {
  const rows = [{ ID: '1', CURSOR: '1.20' }, { ID: '2', CURSOR: '1.25' }];
  const queries = mockSnowflake(t, { NUMERIC_PRECISION: '38', NUMERIC_SCALE: '18' }, rows);
  const first = await read();
  rows.push({ ID: '3', CURSOR: '1.26' });
  assert.deepEqual((await read(first.checkpoint)).records, ['2', '3']);
  assert.ok(queries.some(({ sqlText }) => sqlText.includes('NUMBER(38, 18)')));
  assert.deepEqual(queries.findLast(({ binds }) => binds?.length === 2).binds, ['1.25', '1.26']);
});

test('Snowflake rejects fixed-point cursors with missing numeric metadata', async (t) => {
  mockSnowflake(t, {}, [{ ID: '1', CURSOR: '1.25' }]);
  await assert.rejects(read(), /precision and scale/u);
});

test('Snowflake reports NULL cursors on resume when the table has a maximum or only NULLs', async (t) => {
  const rows = [{ ID: '1', CURSOR: '1.25' }];
  const queries = mockSnowflake(t, { NUMERIC_PRECISION: '38', NUMERIC_SCALE: '18' }, rows);
  const first = await read();
  rows.push({ ID: '2', CURSOR: null });
  await assert.rejects(read(first.checkpoint), /CURSOR.*non-null/u);
  rows.shift();
  await assert.rejects(read(first.checkpoint), /CURSOR.*non-null/u);
  assert.ok(queries.some(({ sqlText }) => sqlText.includes('WHERE "CURSOR" IS NULL')));
  rows.length = 0;
  assert.deepEqual((await read(first.checkpoint)).checkpoint.stream.stream_state, first.checkpoint.stream.stream_state);
});

test('Snowflake keeps 38-digit cursor values exact across syncs', async (t) => {
  const values = [
    '12345678901234567890.123456789012345677',
    '12345678901234567890.123456789012345678',
    '12345678901234567890.123456789012345679',
  ];
  const rows = [{ ID: '1', CURSOR: values[0] }, { ID: '2', CURSOR: values[1] }];
  const queries = mockSnowflake(t, { NUMERIC_PRECISION: '38', NUMERIC_SCALE: '18' }, rows);
  const first = await read();
  assert.equal(first.checkpoint.stream.stream_state.CURSOR, values[1]);
  rows.push({ ID: '3', CURSOR: values[2] });
  assert.deepEqual((await read(first.checkpoint)).records, ['2', '3']);
  assert.deepEqual(queries.findLast(({ binds }) => binds?.length === 2).binds, [values[1], values[2]]);
});
