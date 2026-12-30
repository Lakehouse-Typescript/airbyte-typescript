import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import mysql from 'mysql2/promise';
import { MysqlSource } from '../../dist/connectors/mysql.js';

const connectionString = process.env.AIRBYTE_TEST_MYSQL_URL;

test('MySQL preserves binary, numeric and temporal values in discovered streams', {
  skip: !connectionString, timeout: 45000,
}, async () => {
  const url = new URL(connectionString);
  const database = 'ab_values_' + randomUUID().replaceAll('-', '');
  const connection = { host: url.hostname, port: Number(url.port || 3306),
    user: decodeURIComponent(url.username), password: decodeURIComponent(url.password) };
  const config = { host: connection.host, port: connection.port, username: connection.user,
    password: connection.password, database, ssl_mode: 'disable', table_names: ['items'] };
  const admin = await mysql.createConnection(connection);
  const source = new MysqlSource();
  try {
    await admin.query(`CREATE DATABASE \`${database}\``);
    await admin.query(`CREATE TABLE \`${database}\`.items (id BIGINT PRIMARY KEY, flag TINYINT(1), one_bit BIT(1),
      bits BIT(8), bytes VARBINARY(8), amount DECIMAL(30, 8), happened DATETIME(6), payload JSON)`);
    await admin.query(`INSERT INTO \`${database}\`.items VALUES
      (9007199254740993, 1, b'1', b'10000001', X'00FF', 1234567890123456789012.12345678,
       '2025-02-03 04:05:06.123456', JSON_OBJECT('a', JSON_ARRAY(1, true))),
      (2, 0, b'0', b'00000000', NULL, NULL, NULL, NULL)`);
    for (const integerFlag of [false, true]) {
      const settings = { ...config, treat_tinyint1_as_integer: integerFlag };
      const stream = (await source.discover(settings)).streams[0];
      assert.ok(stream.json_schema.properties.flag.type.includes(integerFlag ? 'integer' : 'boolean'));
      const rows = [];
      for await (const message of source.read(settings, { streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
        if (message.type === 'RECORD') rows.push(message.record.data);
      }
      const large = rows.find((row) => row.id === '9007199254740993');
      assert.ok(large);
      assert.equal(large.flag, integerFlag ? 1 : true);
      assert.equal(large.one_bit, true);
      assert.equal(large.bits, 'gQ==');
      assert.equal(large.bytes, 'AP8=');
      assert.equal(large.amount, '1234567890123456789012.12345678');
      assert.equal(large.happened, '2025-02-03 04:05:06.123456');
      assert.deepEqual(JSON.parse(large.payload), { a: [1, true] });
      const small = rows.find((row) => String(row.id) === '2');
      assert.equal(small.flag, integerFlag ? 0 : false);
      assert.equal(small.one_bit, false);
      assert.equal(small.bytes, null);
    }
  } finally {
    try { await admin.query(`DROP DATABASE IF EXISTS \`${database}\``); } finally { await admin.end(); }
  }
});
