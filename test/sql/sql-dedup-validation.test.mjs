import assert from 'node:assert/strict';
import test from 'node:test';
import sql from 'mssql';
import oracledb from 'oracledb';
import { MssqlDestination } from '../../dist/connectors/mssql.js';
import { OracleDestination } from '../../dist/connectors/oracle.js';

const engines = [
  ['SQL Server', MssqlDestination, { host: 'localhost', database: 'db', username: 'user', ssl_mode: 'disable' }],
  ['Oracle', OracleDestination, { host: 'localhost', username: 'APP', service_name: 'FREEPDB1',
    encryption: { encryption_method: 'unencrypted' } }],
];

for (const [name, Destination, config] of engines) {
  test(name + ' validates deduplication settings before writing', async (t) => {
    const statements = [];
    if (name === 'SQL Server') {
      t.mock.method(sql.ConnectionPool.prototype, 'connect', async function () { return this; });
      t.mock.method(sql.ConnectionPool.prototype, 'close', async () => {});
      t.mock.method(sql.Request.prototype, 'query', async (statement) => {
        statements.push(statement); return { recordset: [] };
      });
    } else {
      t.mock.method(oracledb, 'getConnection', async () => ({
        async close() {}, async execute(statement) { statements.push(statement); return { rows: [] }; },
      }));
    }
    const base = { stream: { name: 'items', namespace: 'APP', json_schema: { type: 'object',
      properties: { id: { type: 'integer' }, nullable: { type: ['integer', 'null'] },
        nested: { type: 'object', properties: { id: { type: 'integer' } } } } } },
    sync_mode: 'incremental', destination_sync_mode: 'append_dedup', primary_key: [['id']] };
    async function write(configured) {
      async function* records() {}
      for await (const _ of new Destination().write(config, { streams: [configured] }, records())) {}
    }
    for (const [changes, expected] of [
      [{ destination_sync_mode: 'update' }, /does not support/u],
      [{ primary_key: [] }, /requires a primary key/u],
      [{ primary_key: [['nested', 'id']] }, /top-level/u],
      [{ primary_key: [['missing']] }, /not present/u],
      [{ primary_key: [['nullable']] }, /nullable/u],
      [{ primary_key: [['nested']] }, /scalar|integer/u],
      [{ primary_key: [['id'], ['id']] }, /more than once/u],
      [{ generation_id: -1 }, /non-negative/u],
      [{ generation_id: 1, minimum_generation_id: 2 }, /cannot exceed/u],
    ]) {
      statements.length = 0;
      await assert.rejects(write({ ...base, ...changes }), expected);
      assert.ok(statements.every((statement) => !/^(?:INSERT|MERGE|DELETE|CREATE|ALTER TABLE)/iu.test(statement.trim())));
    }
    const reserved = structuredClone(base);
    reserved.stream.json_schema.properties._airbyte_generation_id = { type: 'integer' };
    await assert.rejects(write(reserved), /reserved column/u);

    const unbounded = structuredClone(base);
    unbounded.stream.json_schema.properties.id = { type: 'string' };
    await assert.rejects(write(unbounded), /maximum length|bounded string length/u);
    const binary = structuredClone(base);
    binary.stream.json_schema.properties.id = { type: 'string', contentEncoding: 'base64' };
    await assert.rejects(write(binary), /length bound|bounded string length/u);
  });
}
