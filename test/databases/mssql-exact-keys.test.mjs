import assert from 'node:assert/strict';
import test from 'node:test';
import sql from 'mssql';
import { MssqlDestination, MssqlSource } from '../../dist/connectors/mssql.js';

const config = { host: 'localhost', database: 'db', username: 'user', ssl_mode: 'disable' };

test('SQL Server precision-preserving keys survive discovery and deduplication', async (t) => {
  const cases = [
    ['bigint', 20, '-9223372036854775808'],
    ['decimal', 41, '-0.12345678901234567890123456789012345678'],
    ['numeric', 41, '99999999999999999999999999999999999999'],
    ['money', 21, '-922337203685477.5808'],
    ['smallmoney', 12, '-214748.3648'],
    ['date', 10, '2026-12-15', 'date'],
    ['time', 16, '23:59:59.9999999', 'time'],
    ['datetime', 24, '2026-12-15T10:00:00.123Z', 'date-time'],
    ['smalldatetime', 24, '2026-12-15T10:00:00.000Z', 'date-time'],
    ['datetime2', 28, '2026-12-15T10:00:00.1234567Z', 'date-time'],
    ['datetimeoffset', 33, '2026-12-15T10:00:00.1234567-12:00', 'date-time'],
  ];
  let type;
  const statements = [];
  const writes = [];
  t.mock.method(sql.ConnectionPool.prototype, 'connect', async function () { return this; });
  t.mock.method(sql.ConnectionPool.prototype, 'close', async () => {});
  t.mock.method(sql.Transaction.prototype, 'begin', async () => {});
  t.mock.method(sql.Transaction.prototype, 'commit', async () => {});
  t.mock.method(sql.Transaction.prototype, 'rollback', async () => {});
  t.mock.method(sql.Request.prototype, 'query', async function (statement) {
    statements.push(statement);
    const result = (recordset = []) => ({ recordset });
    if (statement.includes('relation_kind')) {
      return result([{ schema_name: 'dbo', table_name: 'items', relation_kind: 'table' }]);
    }
    if (statement.includes('FROM sys.columns AS columns')) {
      return result([{ column_name: 'id', data_type: type, is_nullable: false, ordinal_position: 1,
        max_length: 17, numeric_precision: 38, numeric_scale: 18 }]);
    }
    if (statement.includes('indexes.is_primary_key = 1')) return result([{ column_name: 'id' }]);
    if (statement.startsWith('MERGE ')) writes.push(this.parameters.p0.value);
    return result();
  });
  for (const [sqlType, maxLength, value, format] of cases) {
    type = sqlType;
    const { streams } = await new MssqlSource().discover(config);
    assert.deepEqual(streams[0].json_schema.properties.id, {
      type: 'string', maxLength, ...(format === undefined ? {} : { format }),
    });
    const configured = { stream: streams[0], sync_mode: 'incremental', destination_sync_mode: 'append_dedup' };
    async function* input() {
      yield { type: 'RECORD', record: { stream: 'items', namespace: 'dbo', data: { id: value }, emitted_at: 1 } };
    }
    for await (const _state of new MssqlDestination().write(config, { streams: [configured] }, input())) {
      assert.fail('Unexpected state');
    }
    assert.ok(statements.some((statement) => statement.includes(`[id] NVARCHAR(${maxLength})`)));
    assert.equal(writes.at(-1), value);
  }
});

test('SQL Server binary keys retain their bytes and reject invalid values', async (t) => {
  let byteLength = 17;
  const statements = [];
  const writes = [];
  t.mock.method(sql.ConnectionPool.prototype, 'connect', async function () { return this; });
  t.mock.method(sql.ConnectionPool.prototype, 'close', async () => {});
  t.mock.method(sql.Transaction.prototype, 'begin', async () => {});
  t.mock.method(sql.Transaction.prototype, 'commit', async () => {});
  t.mock.method(sql.Transaction.prototype, 'rollback', async () => {});
  t.mock.method(sql.Request.prototype, 'query', async function (statement) {
    statements.push(statement);
    const result = (recordset = []) => ({ recordset });
    if (statement.includes('relation_kind')) {
      return result([{ schema_name: 'dbo', table_name: 'items', relation_kind: 'table' }]);
    }
    if (statement.includes('FROM sys.columns AS columns')) {
      return result([{ column_name: 'id', data_type: 'varbinary', is_nullable: false, ordinal_position: 1,
        max_length: byteLength, numeric_precision: 0, numeric_scale: 0 }]);
    }
    if (statement.includes('indexes.is_primary_key = 1')) return result([{ column_name: 'id' }]);
    if (statement.startsWith('MERGE ')) writes.push(this.parameters.p0.value);
    return result();
  });
  async function discover() {
    return (await new MssqlSource().discover(config)).streams[0];
  }
  async function write(stream, value) {
    async function* input() {
      yield { type: 'RECORD', record: { stream: 'items', namespace: 'dbo', data: { id: value }, emitted_at: 1 } };
    }
    const configured = { stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup' };
    for await (const _state of new MssqlDestination().write(config, { streams: [configured] }, input())) {
      assert.fail('Unexpected state');
    }
  }
  const stream = await discover();
  assert.deepEqual(stream.json_schema.properties.id, { type: 'string', contentEncoding: 'base64', maxLength: 24 });
  const bytes = Buffer.from([0, 255, 128, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 0]);
  await write(stream, bytes.toString('base64'));
  await write(stream, bytes.toString('base64').replace(/=+$/u, ''));
  assert.deepEqual(writes, [bytes, bytes]);
  assert.ok(statements.some((statement) => statement.includes('[id] VARBINARY(18)')));
  for (const invalid of ['!invalid!', 'AB==', 'A'.repeat(28)]) {
    await assert.rejects(write(stream, invalid), /binary primary key/u);
  }
  assert.equal(writes.length, 2);
  for (byteLength of [-1, 901]) {
    const unbounded = await discover();
    await assert.rejects(write(unbounded, 'AA=='), /binary primary key/u);
  }
});
