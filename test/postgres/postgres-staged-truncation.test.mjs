import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { PostgresDestination } from '../../dist/connectors/postgres.js';

const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;

test('PostgreSQL stages CDC truncation and preserves the target when a later update fails', {
  skip: !connectionString,
}, async () => {
  const url = new URL(connectionString);
  const schema = 'airbyte_truncate_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString });
  const destination = new PostgresDestination();
  const config = {
    host: url.searchParams.get('host') ?? url.hostname, port: Number(url.port || 5432),
    database: decodeURIComponent(url.pathname.slice(1)), username: decodeURIComponent(url.username),
    ssl_mode: 'disable', write_batch_size: 1,
    ...(url.password ? { password: decodeURIComponent(url.password) } : {}),
  };
  const stream = {
    name: 'items', namespace: schema, source_defined_primary_key: [['id']],
    json_schema: { type: 'object', properties: {
      id: { type: 'integer' }, value: { type: 'string' }, detail: { type: ['string', 'null'] },
      _ab_cdc_deleted_at: { type: ['string', 'null'] }, _ab_cdc_truncate: { type: 'boolean' },
    } },
  };
  const configured = { stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup', generation_id: 1 };
  const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'items', namespace: schema }, stream_state: { id: 1 } } };
  async function* messages(rows) {
    for (const data of rows) yield { type: 'RECORD', record: { stream: 'items', namespace: schema, emitted_at: 1, data } };
    yield { type: 'STATE', state };
  }
  async function write(settings, rows) {
    const acknowledged = [];
    for await (const checkpoint of destination.write(config, { streams: [{ ...configured, ...settings }] }, messages(rows))) {
      acknowledged.push(checkpoint);
    }
    return acknowledged;
  }
  const read = async () => (await admin.query(
    `SELECT id::integer AS id, value, detail, _airbyte_generation_id::integer AS generation FROM "${schema}".items ORDER BY id`,
  )).rows;
  try {
    await write({}, [{ id: 1, value: 'old', detail: 'first' }, { id: 2, value: 'old', detail: 'second' }]);
    const refresh = { generation_id: 2, minimum_generation_id: 2 };
    await assert.rejects(write(refresh, [{ _ab_cdc_truncate: true }, { id: 9, value: 'missing baseline' }]),
      /no destination baseline/u);
    assert.deepEqual(await read(), [
      { id: 1, value: 'old', detail: 'first', generation: 1 },
      { id: 2, value: 'old', detail: 'second', generation: 1 },
    ]);
    assert.deepEqual(await write(refresh, [
      { _ab_cdc_truncate: true },
      { id: 3, value: 'new', detail: 'kept' },
      { id: 3, value: 'updated' },
    ]), [state]);
    assert.deepEqual(await read(), [{ id: 3, value: 'updated', detail: 'kept', generation: 2 }]);
    const tables = await admin.query('SELECT table_name FROM information_schema.tables WHERE table_schema = $1', [schema]);
    assert.deepEqual(tables.rows.map((row) => row.table_name), ['items']);
  } finally {
    try { await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`); }
    finally { await admin.end(); }
  }
});
