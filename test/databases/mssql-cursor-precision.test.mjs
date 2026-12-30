import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { PassThrough } from 'node:stream';
import test from 'node:test';
import sql from 'mssql';
import { MssqlSource } from '../../dist/connectors/mssql.js';

const config = { host: 'localhost', database: 'db', username: 'user', ssl_mode: 'disable',
  cursor_fields: { 'dbo.items': 'cursor_value' }, checkpoint_interval: 1 };
const catalog = { streams: [{
  stream: { name: 'items', namespace: 'dbo', json_schema: { type: 'object' } },
  sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: ['cursor_value'],
}] };

async function read(state) {
  const records = [];
  let checkpoint;
  for await (const message of new MssqlSource().read(config, catalog, state ? [state] : undefined)) {
    if (message.type === 'RECORD') records.push(message.record.data);
    if (message.type === 'STATE') checkpoint = message.state;
  }
  return { records, checkpoint };
}

function mockMssql(t, type, precision, scale, values) {
  const queries = [];
  t.mock.method(sql.ConnectionPool.prototype, 'connect', async function () { return this; });
  t.mock.method(sql.ConnectionPool.prototype, 'close', async () => {});
  t.mock.method(sql.ConnectionPool.prototype, 'request', () => {
    const inputs = {};
    let stream;
    const request = {
      input(name, ...args) { inputs[name] = args.at(-1); return this; },
      toReadableStream() { stream = new PassThrough({ objectMode: true }); return stream; },
      query(text) {
        if (text.includes('FROM sys.tables AS tables')) {
          return Promise.resolve({ recordset: [{ schema_name: 'dbo', table_name: 'items', relation_kind: 'table' }] });
        }
        if (text.includes('FROM sys.columns AS columns')) {
          return Promise.resolve({ recordset: [
            { column_name: 'id', data_type: 'int', is_nullable: false, ordinal_position: 1, max_length: 4,
              numeric_precision: 10, numeric_scale: 0 },
            { column_name: 'cursor_value', data_type: type, is_nullable: true, ordinal_position: 2, max_length: 16,
              numeric_precision: precision, numeric_scale: scale },
          ] });
        }
        assert.ok(stream);
        assert.equal(this.arrayRowMode, true);
        queries.push({ text, inputs });
        assert.match(text, /ORDER BY airbyte_source\.\[cursor_value\]/u);
        const bound = inputs.cursor;
        const index = bound === undefined ? 0 : values.indexOf(String(bound).replace(/Z$/u, ''));
        assert.ok(index >= 0, 'Unexpected cursor: ' + bound);
        queueMicrotask(() => {
          for (let i = index; i < values.length; i++) stream.write([i + 1, values[i]]);
          stream.end();
        });
        return Promise.resolve({});
      },
    };
    return request;
  });
  return queries;
}

test('SQL Server preserves columns named like object properties', async (t) => {
  const names = ['__proto__', 'constructor', 'toString', 'id'];
  const values = [['first', 'a', 'one', 1], ['second', 'b', 'two', 2]];
  t.mock.method(sql.ConnectionPool.prototype, 'connect', async function () { return this; });
  t.mock.method(sql.ConnectionPool.prototype, 'close', async () => {});
  t.mock.method(sql.ConnectionPool.prototype, 'request', () => {
    let stream;
    let cursor;
    return {
      input(name, value) { if (name === 'cursor') cursor = value; return this; },
      toReadableStream() { stream = new PassThrough({ objectMode: true }); return stream; },
      query(text) {
        if (text.includes('FROM sys.tables AS tables')) {
          return Promise.resolve({ recordset: [{ schema_name: 'dbo', table_name: 'items', relation_kind: 'table' }] });
        }
        if (text.includes('FROM sys.columns AS columns')) {
          return Promise.resolve({ recordset: names.map((name, index) => ({ column_name: name,
            data_type: name === 'id' ? 'int' : 'varchar', is_nullable: false, ordinal_position: index + 1,
            max_length: 30, numeric_precision: 10, numeric_scale: 0 })) });
        }
        assert.equal(this.arrayRowMode, true);
        queueMicrotask(() => {
          for (const row of values) if (cursor === undefined || row[1] >= cursor) stream.write(row);
          stream.end();
        });
        return Promise.resolve({});
      },
    };
  });
  const settings = { ...config, cursor_fields: { 'dbo.items': 'constructor' } };
  const configured = { streams: [{ ...catalog.streams[0], cursor_field: ['constructor'] }] };
  async function run(state) {
    const messages = [];
    for await (const message of new MssqlSource().read(settings, configured, state ? [state] : undefined)) {
      messages.push(message);
    }
    return { records: messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data),
      state: messages.findLast((message) => message.type === 'STATE').state };
  }
  const first = await run();
  assert.deepEqual(first.records, values.map((row) => Object.fromEntries(names.map((name, index) => [name, row[index]]))));
  assert.equal(first.state.stream.stream_state.constructor, 'b');
  const second = await run(first.state);
  assert.deepEqual(second.records, [first.records[1]]);
});

test('SQL Server preserves decimal precision and replays unmarked legacy cursors', async (t) => {
  const values = [
    '12345678901234567890.123456789012345677',
    '12345678901234567890.123456789012345678',
    '12345678901234567890.123456789012345679',
  ];
  const queries = mockMssql(t, 'decimal', 38, 18, values);
  const legacy = { type: 'STREAM', stream: {
    stream_descriptor: { name: 'items', namespace: 'dbo' }, stream_state: { cursor_value: 12345678901234567000 },
  } };
  const first = await read(legacy);
  assert.deepEqual(first.records.map((row) => row.cursor_value), values);
  assert.equal(queries[0].inputs.cursor, undefined);
  assert.match(queries[0].text, /CONVERT\(varchar\(100\), airbyte_source\.\[cursor_value\]\)/u);
  assert.equal(first.checkpoint.stream.stream_state.cursor_value, values[2]);
  const second = await read(first.checkpoint);
  assert.deepEqual(second.records.map((row) => row.cursor_value), [values[2]]);
  assert.match(queries[1].text, /CONVERT\(decimal\(38, 18\), @cursor\)/u);
  assert.equal(queries[1].inputs.cursor, values[2]);
});

test('SQL Server preserves datetime2 fractional seconds across checkpoints', async (t) => {
  const values = ['2026-12-15T10:00:00.1234566', '2026-12-15T10:00:00.1234567'];
  const queries = mockMssql(t, 'datetime2', 27, 7, values);
  const first = await read();
  assert.deepEqual(first.records.map((row) => row.cursor_value), values.map((value) => value + 'Z'));
  assert.match(queries[0].text, /CONVERT\(varchar\(48\), airbyte_source\.\[cursor_value\], 126\)/u);
  const second = await read(first.checkpoint);
  assert.deepEqual(second.records.map((row) => row.cursor_value), [values[1] + 'Z']);
  assert.match(queries[1].text, /CONVERT\(datetime2\(7\), @cursor\)/u);
  assert.equal(queries[1].inputs.cursor, values[1]);
});

test('SQL Server validates fixed-point cursor metadata', async (t) => {
  mockMssql(t, 'decimal', 0, 18, ['1.25']);
  await assert.rejects(read(), /precision and scale/u);
});

test('SQL Server keeps money scale and time precision in source projections', async (t) => {
  const queries = mockMssql(t, 'money', 19, 4, ['1.0000', '2.3456']);
  const first = await read();
  const second = await read(first.checkpoint);
  assert.deepEqual(second.records.map((row) => row.cursor_value), ['2.3456']);
  assert.match(queries[0].text, /CONVERT\(varchar\(100\), airbyte_source\.\[cursor_value\], 2\)/u);
  assert.match(queries[1].text, /CONVERT\(money, @cursor\)/u);
});

test('SQL Server preserves time precision across checkpoints', async (t) => {
  const values = ['10:00:00.1234566', '10:00:00.1234567'];
  const queries = mockMssql(t, 'time', 16, 7, values);
  const first = await read();
  const second = await read(first.checkpoint);
  assert.deepEqual(second.records.map((row) => row.cursor_value), [values[1]]);
  assert.match(queries[1].text, /CONVERT\(time\(7\), @cursor\)/u);
  assert.equal(queries[1].inputs.cursor, values[1]);
});

test('SQL Server preserves native decimal and datetime2 values across syncs', {
  skip: !process.env.AIRBYTE_TEST_MSSQL_URL,
}, async () => {
  const url = new URL(process.env.AIRBYTE_TEST_MSSQL_URL);
  const name = 'ab_cursor_' + randomUUID().replaceAll('-', '');
  const connection = {
    server: url.hostname, port: Number(url.port || 1433), database: decodeURIComponent(url.pathname.slice(1)),
    user: decodeURIComponent(url.username), password: decodeURIComponent(url.password),
    options: { encrypt: false, trustServerCertificate: true },
  };
  const pool = await new sql.ConnectionPool(connection).connect();
  const sourceConfig = {
    host: connection.server, port: connection.port, database: connection.database,
    username: connection.user, password: connection.password, ssl_mode: 'disable', checkpoint_interval: 1,
  };
  const values = [
    '12345678901234567890.123456789012345677',
    '12345678901234567890.123456789012345678',
    '12345678901234567890.123456789012345679',
  ];
  const times = ['2026-12-15T10:00:00.1234565', '2026-12-15T10:00:00.1234566', '2026-12-15T10:00:00.1234567'];
  async function insert(index) {
    await pool.request().query(
      'INSERT INTO dbo.[' + name + '] VALUES (' + (index + 1)
      + ", CONVERT(decimal(38,18), '" + values[index] + "'), CONVERT(datetime2(7), '" + times[index] + "', 126))",
    );
  }
  async function sync(field, state) {
    const records = [];
    let checkpoint;
    const catalog = { streams: [{
      stream: { name, namespace: 'dbo', json_schema: { type: 'object' } },
      sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: [field],
    }] };
    const settings = { ...sourceConfig, cursor_fields: { ['dbo.' + name]: field } };
    for await (const message of new MssqlSource().read(settings, catalog, state ? [state] : undefined)) {
      if (message.type === 'RECORD') records.push(message.record.data);
      if (message.type === 'STATE') checkpoint = message.state;
    }
    return { records, checkpoint };
  }
  try {
    await pool.request().query('CREATE TABLE dbo.[' + name + '] (id int, amount decimal(38,18), changed_at datetime2(7))');
    await insert(0);
    await insert(1);
    const amount = await sync('amount');
    const changed = await sync('changed_at');
    assert.deepEqual(amount.records.map((row) => row.amount), values.slice(0, 2));
    assert.deepEqual(changed.records.map((row) => row.changed_at), times.slice(0, 2).map((value) => value + 'Z'));
    await insert(2);
    assert.deepEqual((await sync('amount', amount.checkpoint)).records.map((row) => row.amount), values.slice(1));
    assert.deepEqual((await sync('changed_at', changed.checkpoint)).records.map((row) => row.changed_at),
      times.slice(1).map((value) => value + 'Z'));
  } finally {
    try { await pool.request().query('DROP TABLE IF EXISTS dbo.[' + name + ']'); } finally { await pool.close(); }
  }
});
