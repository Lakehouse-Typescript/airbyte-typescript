import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import sql from 'mssql';
import { MssqlDestination, MssqlSource } from '../../dist/connectors/mssql.js';

test('SQL Server round-trips binary, decimal and temporal deduplication keys', {
  skip: !process.env.AIRBYTE_TEST_MSSQL_URL,
}, async () => {
  const url = new URL(process.env.AIRBYTE_TEST_MSSQL_URL);
  const suffix = randomUUID().replaceAll('-', '');
  const source = 'ab_keys_src_' + suffix;
  const target = 'ab_keys_dst_' + suffix;
  const connection = {
    server: url.hostname, port: Number(url.port || 1433), database: decodeURIComponent(url.pathname.slice(1)),
    user: decodeURIComponent(url.username), password: decodeURIComponent(url.password),
    options: { encrypt: false, trustServerCertificate: true },
  };
  const pool = await new sql.ConnectionPool(connection).connect();
  const config = {
    host: connection.server, port: connection.port, database: connection.database,
    username: connection.user, password: connection.password, ssl_mode: 'disable',
  };
  const amount = '-12345678901234567890.123456789012345678';
  const timestamp = '2026-12-15T10:00:00.1234567';
  try {
    await pool.request().query(
      'CREATE TABLE dbo.[' + source + '] (id varbinary(16) NOT NULL, amount decimal(38,18) NOT NULL, '
      + 'changed_at datetime2(7) NOT NULL, label nvarchar(20), PRIMARY KEY (id, amount, changed_at))',
    );
    await pool.request().query(
      'INSERT INTO dbo.[' + source + '] VALUES '
      + "(0x00FF, CONVERT(decimal(38,18), '" + amount + "'), CONVERT(datetime2(7), '" + timestamp + "', 126), N'first'), "
      + "(0x01FF, CONVERT(decimal(38,18), '" + amount + "'), CONVERT(datetime2(7), '" + timestamp + "', 126), N'second')",
    );
    const sourceConfig = { ...config, table_names: ['dbo.' + source] };
    const stream = (await new MssqlSource().discover(sourceConfig)).streams[0];
    const configured = { stream, sync_mode: 'full_refresh', destination_sync_mode: 'append_dedup', destination_object_name: target };
    const records = [];
    async function* read() {
      for await (const message of new MssqlSource().read(sourceConfig, { streams: [configured] })) {
        if (message.type === 'RECORD') records.push(structuredClone(message.record));
        yield message;
      }
    }
    for await (const _state of new MssqlDestination().write(config, { streams: [configured] }, read())) {}
    assert.equal(records.length, 2);
    const record = records.find((entry) => entry.data.id === 'AP8=');
    assert.ok(record);
    async function* update() {
      yield { type: 'RECORD', record: { ...record, data: { ...record.data, label: 'updated' } } };
    }
    const incremental = { ...configured, sync_mode: 'incremental' };
    for await (const _state of new MssqlDestination().write(config, { streams: [incremental] }, update())) {}
    const result = await pool.request().query(
      'SELECT id, amount, changed_at, label FROM dbo.[' + target + '] ORDER BY id',
    );
    assert.deepEqual(result.recordset, [
      { id: Buffer.from([0, 255]), amount, changed_at: timestamp + 'Z', label: 'updated' },
      { id: Buffer.from([1, 255]), amount, changed_at: timestamp + 'Z', label: 'second' },
    ]);
  } finally {
    try {
      await pool.request().query('DROP TABLE IF EXISTS dbo.[' + target + ']');
      await pool.request().query('DROP TABLE IF EXISTS dbo.[' + source + ']');
    } finally { await pool.close(); }
  }
});
