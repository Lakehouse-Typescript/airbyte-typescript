import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import mysql from 'mysql2/promise';
import pg from 'pg';
import { MysqlDestination } from '../../dist/connectors/mysql.js';
import { PostgresDestination } from '../../dist/connectors/postgres.js';

for (const engine of ['MySQL', 'PostgreSQL']) {
  const connectionString = process.env[engine === 'MySQL' ? 'AIRBYTE_TEST_MYSQL_URL' : 'AIRBYTE_TEST_POSTGRES_URL'];
  test(engine + ' applies CDC deletes and truncates and clears selected tables', { skip: !connectionString }, async () => {
    const url = new URL(connectionString);
    const name = 'ab_cdc_write_' + randomUUID().replaceAll('-', '');
    const connection = { host: url.hostname, port: Number(url.port || (engine === 'MySQL' ? 3306 : 5432)),
      user: decodeURIComponent(url.username), ...(url.password ? { password: decodeURIComponent(url.password) } : {}) };
    const config = { host: connection.host, port: connection.port, username: connection.user,
      ...(connection.password ? { password: connection.password } : {}), ssl_mode: 'disable', write_batch_size: 1,
      database: engine === 'MySQL' ? name : decodeURIComponent(url.pathname.slice(1)) };
    const admin = engine === 'MySQL' ? await mysql.createConnection(connection) : new pg.Pool({ connectionString });
    const destination = engine === 'MySQL' ? new MysqlDestination() : new PostgresDestination();
    const quote = (value) => engine === 'MySQL' ? '`' + value + '`' : '"' + value + '"';
    const table = quote(name) + '.' + quote('items');
    const stream = { name: 'items', ...(engine === 'PostgreSQL' ? { namespace: name } : {}),
      source_defined_primary_key: [['id']], json_schema: { type: 'object', properties: {
        id: { type: 'integer' }, value: { type: 'string' }, _ab_cdc_deleted_at: { type: ['null', 'string'] },
        _ab_cdc_truncate: { type: 'boolean' },
      } } };
    const configured = { stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup' };
    const catalog = { streams: [configured] };
    async function write(rows) {
      async function* messages() {
        for (const data of rows) yield { type: 'RECORD', record: { stream: 'items',
          ...(stream.namespace ? { namespace: stream.namespace } : {}), data, emitted_at: 1 } };
      }
      for await (const _ of destination.write(config, catalog, messages())) {}
    }
    async function rows() {
      const result = await admin.query('SELECT id, value FROM ' + table + ' ORDER BY id');
      return (engine === 'MySQL' ? result[0] : result.rows).map((row) => [Number(row.id), row.value]);
    }
    const create = engine === 'MySQL' ? 'CREATE DATABASE ' : 'CREATE SCHEMA ';
    const drop = engine === 'MySQL' ? 'DROP DATABASE IF EXISTS ' : 'DROP SCHEMA IF EXISTS ';
    try {
      await admin.query(create + quote(name));
      assert.equal((await destination.check(config)).status, 'SUCCEEDED');
      await write([{ id: 1, value: 'one' }, { id: 2, value: 'two' }]);
      await write([{ id: 1, _ab_cdc_deleted_at: '2025-01-01' }]);
      assert.deepEqual(await rows(), [[2, 'two']]);
      await assert.rejects(write([{ _ab_cdc_deleted_at: '2025-01-01' }]), /missing primary key/u);
      assert.deepEqual(await rows(), [[2, 'two']]);
      if (engine === 'PostgreSQL') {
        await assert.rejects(write([{ id: 99 }]), /no destination baseline/u);
      }
      await write([{ _ab_cdc_truncate: true }, { id: 3, value: 'three' }]);
      assert.deepEqual(await rows(), [[3, 'three']]);
      await destination.clear(config, catalog);
      assert.deepEqual(await rows(), []);
      await destination.clear(config, { streams: [{ ...configured, stream: { ...stream, name: 'missing' } }] });
    } finally {
      try { await admin.query(drop + quote(name) + (engine === 'PostgreSQL' ? ' CASCADE' : '')); }
      finally { await admin.end(); }
    }
  });
}
