import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { PostgresSource } from '../../dist/connectors/postgres.js';

const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;

test('PostgreSQL validates source cursors and saved state before advancing', {
  skip: !connectionString, timeout: 45000,
}, async () => {
  const url = new URL(connectionString);
  const schema = 'ab_cursor_validation_' + randomUUID().replaceAll('-', '');
  const name = schema + '.items';
  const config = { host: url.searchParams.get('host') ?? url.hostname, port: Number(url.port || 5432),
    database: decodeURIComponent(url.pathname.slice(1)), username: decodeURIComponent(url.username),
    ssl_mode: 'disable', schemas: [schema], ...(url.password ? { password: decodeURIComponent(url.password) } : {}) };
  const admin = new pg.Pool({ connectionString });
  const source = new PostgresSource();
  try {
    await admin.query(`CREATE SCHEMA ${schema}`);
    await admin.query(`CREATE TABLE ${schema}.items (id integer PRIMARY KEY, cursor_value numeric, payload jsonb)`);
    await admin.query(`CREATE VIEW ${schema}.view_items AS SELECT * FROM ${schema}.items`);
    await admin.query(`INSERT INTO ${schema}.items VALUES (1, 1, '{}')`);
    const streams = (await source.discover(config)).streams;
    const items = streams.find((stream) => stream.name === 'items');
    const view = streams.find((stream) => stream.name === 'view_items');
    const cursorConfig = { ...config, cursor_fields: { [name]: 'cursor_value' } };
    async function read(settings, stream = items, cursorField, state) {
      const messages = [];
      const saved = state === undefined ? undefined : [{ type: 'STREAM', stream: {
        stream_descriptor: { name: stream.name, namespace: schema }, stream_state: state,
      } }];
      for await (const message of source.read(settings, { streams: [{ stream, sync_mode: 'incremental',
        destination_sync_mode: 'append', ...(cursorField ? { cursor_field: cursorField } : {}) }] }, saved,
      AbortSignal.timeout(15000))) messages.push(message);
      return messages;
    }

    await assert.rejects(source.discover({ ...config, schemas: 'invalid' }), /schemas must be/u);
    await assert.rejects(source.discover({ ...config, table_names: 'invalid' }), /table_names must be/u);
    await assert.rejects(source.discover({ ...config, cursor_fields: [] }), /cursor_fields must map/u);
    await assert.rejects(source.discover({ ...config, cursor_fields: { [name]: '' } }), /non-empty column names/u);
    await assert.rejects(source.discover({ ...config, cursor_fields: { [name]: 'missing' } }), /cursor column missing/u);
    await assert.rejects(source.discover({ ...config, cursor_fields: { [name]: 'payload' } }), /must use a text, numeric, date, or time/u);
    await assert.rejects(read(config), /requires a configured cursor_fields/u);
    await assert.rejects(read(cursorConfig, { ...items, name: 'missing' }), /not available/u);
    await assert.rejects(read(cursorConfig, items, ['id']), /must use its configured cursor field/u);
    await assert.rejects(read({ ...config, cursor_fields: { [name]: 'missing' } }), /cursor column missing/u);
    await assert.rejects(read({ ...config, replication_method: 'invalid' }), /replication_method must be an object/u);

    const xmin = { ...config, replication_method: { method: 'Xmin' } };
    await assert.rejects(read(xmin, view), /Xmin incremental stream.*must be/u);
    await assert.rejects(read(xmin, items, undefined, { xmin: -1 }), /non-negative transaction ID/u);
    await assert.rejects(read(xmin, items, undefined, { xmin: '4294967296' }), /wraparound or epoch change/u);
    assert.ok((await read(xmin, items, undefined, { xmin: 0 })).some((message) => message.type === 'STATE'));
    await assert.rejects(read(cursorConfig, items, undefined, { cursor_value: 0 }), /must use one consistent type/u);
    await admin.query(`INSERT INTO ${schema}.items VALUES (2, NULL, '{}')`);
    await assert.rejects(read(cursorConfig), /must contain non-null/u);
    await admin.query(`DELETE FROM ${schema}.items WHERE id = 2`);
    for (const value of ['NaN', 'Infinity', '-Infinity']) {
      await admin.query(`UPDATE ${schema}.items SET cursor_value = $1::numeric`, [value]);
      await assert.rejects(read(cursorConfig), /cannot contain NaN or infinity/u);
    }
  } finally {
    try { await admin.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`); } finally { await admin.end(); }
  }
});
