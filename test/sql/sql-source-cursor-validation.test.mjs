import assert from 'node:assert/strict';
import test from 'node:test';
import sql from 'mssql';
import oracledb from 'oracledb';
import { MssqlSource } from '../../dist/connectors/mssql.js';
import { OracleSource } from '../../dist/connectors/oracle.js';

for (const engine of ['SQL Server', 'Oracle']) {
  test(engine + ' validates source cursor configuration', async (t) => {
    const isOracle = engine === 'Oracle';
    if (isOracle) {
      t.mock.method(oracledb, 'getConnection', async () => ({ async close() {}, async execute(statement) {
        if (statement.includes('FROM all_tables')) {
          return { rows: [{ OWNER: 'APP', RELATION_NAME: 'items', RELATION_KIND: 'TABLE' }] };
        }
        if (statement.includes('FROM all_tab_columns')) return { rows: [
          { COLUMN_NAME: 'id', DATA_TYPE: 'NUMBER', DATA_LENGTH: 22, NULLABLE: 'N', ORDINAL_POSITION: 1 },
          { COLUMN_NAME: 'blob', DATA_TYPE: 'BLOB', DATA_LENGTH: 10, NULLABLE: 'Y', ORDINAL_POSITION: 2 },
        ] };
        if (statement.includes('FROM all_constraints')) return { rows: [] };
        throw new Error('Unexpected query: ' + statement);
      } }));
    } else {
      t.mock.method(sql.ConnectionPool.prototype, 'connect', async function () { return this; });
      t.mock.method(sql.ConnectionPool.prototype, 'close', async () => {});
      t.mock.method(sql.Request.prototype, 'query', async (statement) => {
        if (statement.includes('relation_kind')) return { recordset: [{ schema_name: 'APP', table_name: 'items', relation_kind: 'table' }] };
        if (statement.includes('FROM sys.columns AS columns')) return { recordset: [
          { column_name: 'id', data_type: 'int', is_nullable: false, ordinal_position: 1, max_length: 4 },
          { column_name: 'blob', data_type: 'varbinary', is_nullable: true, ordinal_position: 2, max_length: 10 },
        ] };
        if (statement.includes('indexes.is_primary_key = 1')) return { recordset: [] };
        throw new Error('Unexpected query: ' + statement);
      });
    }
    const source = isOracle ? new OracleSource() : new MssqlSource();
    const config = isOracle
      ? { host: 'localhost', username: 'APP', service_name: 'FREEPDB1', schemas: ['APP'],
        encryption: { encryption_method: 'unencrypted' } }
      : { host: 'localhost', database: 'db', username: 'user', ssl_mode: 'disable' };
    for (const cursor_fields of [[], { '': 'id' }, { 'APP.items': '' }, { 'APP.items': 1 },
      { 'APP.missing': 'id' }, { 'APP.items': 'missing' }, { 'APP.items': 'blob' }]) {
      await assert.rejects(source.discover({ ...config, cursor_fields }), /cursor|column|unavailable/iu);
    }
    const settings = { ...config, cursor_fields: { 'APP.items': 'id' } };
    const [stream] = (await source.discover(settings)).streams;
    assert.deepEqual(stream.default_cursor_field, ['id']);
    async function read(settings, configured) {
      for await (const _ of source.read(settings, { streams: [configured] })) {}
    }
    const configured = { stream, sync_mode: 'incremental', destination_sync_mode: 'append' };
    await assert.rejects(read(config, { ...configured, stream: { ...stream, default_cursor_field: undefined } }), /requires.*cursor/u);
    await assert.rejects(read(settings, { ...configured, cursor_field: ['blob'] }), /must use its configured cursor/u);
    await assert.rejects(read(settings, { ...configured, stream: { ...stream, name: 'missing' } }), /not available/u);
    if (!isOracle) await assert.rejects(source.discover({ ...config, replication_method: 'other' }), /replication_method/u);
  });
}
