import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { PostgresSource } from '../../dist/connectors/postgres.js';

const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;
const quote = (name) => `"${name.replaceAll('"', '""')}"`;

test('PostgreSQL source distinguishes schema and table names containing dots', { skip: !connectionString }, async () => {
  const url = new URL(connectionString);
  const config = { host: url.searchParams.get('host') ?? url.hostname, port: Number(url.port || 5432),
    database: decodeURIComponent(url.pathname.slice(1)), username: decodeURIComponent(url.username), ssl_mode: 'disable',
    ...(url.password ? { password: decodeURIComponent(url.password) } : {}) };
  const schema = 'airbyte_source_' + randomUUID().replaceAll('-', '');
  const dotted = schema + '.part';
  const first = `${quote(schema)}.${quote('part.items')}`;
  const second = `${quote(dotted)}.${quote('items')}`;
  const admin = new pg.Pool({ connectionString });
  const source = new PostgresSource();
  try {
    await admin.query(`CREATE SCHEMA ${quote(schema)}`);
    await admin.query(`CREATE SCHEMA ${quote(dotted)}`);
    await admin.query(`CREATE TABLE ${first} (id integer PRIMARY KEY)`);
    await admin.query(`CREATE TABLE ${second} (id integer PRIMARY KEY)`);
    await admin.query(`INSERT INTO ${first} VALUES (1)`);
    await admin.query(`INSERT INTO ${second} VALUES (2)`);
    const baseConfig = { ...config, schemas: [schema, dotted] };
    await assert.rejects(source.discover({ ...baseConfig, table_names: [`${schema}.part.items`] }), /ambiguous/);
    const selected = { ...baseConfig, table_names: [first, second], cursor_fields: { [first]: 'id', [second]: 'id' } };
    const catalog = await source.discover(selected);
    assert.equal(catalog.streams.length, 2);
    const configured = { streams: catalog.streams.map((stream) => ({ stream, sync_mode: 'incremental',
      destination_sync_mode: 'append', cursor_field: ['id'] })) };
    const messages = [];
    for await (const message of source.read(selected, configured)) messages.push(message);
    const rows = messages.filter((message) => message.type === 'RECORD')
      .map(({ record }) => [record.namespace, record.stream, record.data.id]);
    assert.deepEqual(rows, [[schema, 'part.items', 1], [dotted, 'items', 2]]);
    assert.equal(messages.filter((message) => message.type === 'STATE').length, 2);
    await assert.rejects(source.discover({ ...baseConfig, table_names: [first, first] }), /more than once/);
  } finally {
    try {
      await admin.query(`DROP SCHEMA IF EXISTS ${quote(schema)} CASCADE`);
      await admin.query(`DROP SCHEMA IF EXISTS ${quote(dotted)} CASCADE`);
    } finally {
      await admin.end();
    }
  }
});
