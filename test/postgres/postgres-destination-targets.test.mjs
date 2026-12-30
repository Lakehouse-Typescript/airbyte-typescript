import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { PostgresDestination } from '../../dist/connectors/postgres.js';

const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;

function stream(name, namespace, properties = { id: { type: 'integer' } }, target = name) {
  return { stream: { name, namespace, json_schema: { type: 'object', properties, additionalProperties: true },
    supported_sync_modes: ['full_refresh'] }, sync_mode: 'full_refresh', destination_sync_mode: 'append',
    destination_object_name: target };
}

async function consume(messages) { for await (const _ of messages) {} }
async function* records(...messages) { yield* messages; }

test('PostgreSQL validates destination identifiers before writing or clearing', { skip: !connectionString }, async () => {
  const url = new URL(connectionString);
  const config = { host: url.searchParams.get('host') ?? url.hostname, port: Number(url.port || 5432),
    database: decodeURIComponent(url.pathname.slice(1)), username: decodeURIComponent(url.username), ssl_mode: 'disable',
    ...(url.password ? { password: decodeURIComponent(url.password) } : {}) };
  const schema = 'airbyte_target_' + randomUUID().replaceAll('-', '');
  const dottedSchema = schema + '.part';
  const admin = new pg.Pool({ connectionString });
  const destination = new PostgresDestination();
  try {
    const limit = Number((await admin.query('SHOW max_identifier_length')).rows[0].max_identifier_length);
    const tooLong = 'ä'.repeat(Math.floor(limit / 2) + 1);
    const bad = { streams: [stream('valid', schema), stream('invalid', schema, undefined, tooLong)] };
    await assert.rejects(consume(destination.write(config, bad, records())), /exceeding the server limit/);
    await assert.rejects(destination.clear(config, bad), /exceeding the server limit/);
    assert.equal((await admin.query('SELECT 1 FROM pg_namespace WHERE nspname = $1', [schema])).rowCount, 0);

    const badColumn = { streams: [stream('invalid', schema, { [tooLong]: { type: 'string' } })] };
    await assert.rejects(consume(destination.write(config, badColumn, records())), /exceeding the server limit/);
    assert.equal((await admin.query('SELECT 1 FROM pg_namespace WHERE nspname = $1', [schema])).rowCount, 0);

    const distinct = { streams: [stream('one', schema, undefined, 'part.table'),
      stream('two', dottedSchema, undefined, 'table')] };
    await consume(destination.write(config, distinct, records()));
    const duplicate = { streams: [stream('one', schema, undefined, 'part.table'),
      stream('two', schema, undefined, 'part.table')] };
    await assert.rejects(destination.clear(config, duplicate), /Multiple streams target/);

    const dynamic = { streams: [stream('one', schema, undefined, 'part.table')] };
    await assert.rejects(consume(destination.write(config, dynamic, records({ type: 'RECORD',
      record: { stream: 'one', namespace: schema, emitted_at: 1, data: { id: 1, [tooLong]: 'x' } } }))),
    /exceeding the server limit/);
    const columns = await admin.query('SELECT column_name FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2',
      [schema, 'part.table']);
    assert.deepEqual(columns.rows.map((row) => row.column_name), ['id']);
  } finally {
    try {
      await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
      await admin.query(`DROP SCHEMA IF EXISTS "${dottedSchema}" CASCADE`);
    } finally {
      await admin.end();
    }
  }
});
