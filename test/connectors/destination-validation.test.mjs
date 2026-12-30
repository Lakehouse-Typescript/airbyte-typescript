import assert from 'node:assert/strict';
import test from 'node:test';
import { MysqlDestination } from '../../dist/connectors/mysql.js';
import { OracleDestination } from '../../dist/connectors/oracle.js';
import { PostgresDestination } from '../../dist/connectors/postgres.js';
import { SnowflakeDestination } from '../../dist/connectors/snowflake.js';

async function* messages() {}

async function consume(destination) {
  for await (const _state of destination) {}
}

test('validates batch sizes before opening database connections', async () => {
  for (const Destination of [MysqlDestination, OracleDestination, PostgresDestination]) {
    await assert.rejects(
      consume(new Destination().write({ write_batch_size: 0 }, { streams: [] }, messages())),
      /write_batch_size must be a positive integer/,
    );
  }
});

test('validates Snowflake streams before opening a connection', async () => {
  const config = { host: 'example.snowflakecomputing.com', role: 'role', warehouse: 'warehouse',
    database: 'database', schema: 'schema', credentials: { auth_type: 'Programmatic Access Token',
      programmatic_access_token: 'token' } };
  const catalog = { streams: [{ stream: { name: 'items', json_schema: { type: 'object' } },
    sync_mode: 'full_refresh', destination_sync_mode: 'update' }] };
  await assert.rejects(consume(new SnowflakeDestination().write(config, catalog, messages())),
    /Snowflake destination does not support update/);
});
