import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { RedshiftSource } from '../../dist/connectors/redshift-source.js';

const config = { host: 'localhost', database: 'db', username: 'user', ssl_mode: 'require' };
const relations = [
  { table_schema: 'a.b', table_name: 'c', table_type: 'BASE TABLE' },
  { table_schema: 'a', table_name: 'b.c', table_type: 'BASE TABLE' },
];

function sourceWithRelations(available = relations) {
  return new RedshiftSource({ clientFactory() {
    return {
      async connect() {},
      async end() {},
      query(statement) {
        if (typeof statement !== 'string') {
          const text = statement.text;
          const value = text.includes('"a.b"."c"') ? 1 : text.includes('"a"."b.c"') ? 2 : undefined;
          assert.notEqual(value, undefined, text);
          let read = false;
          return { async read() { if (read) return []; read = true; return [{ id: value }]; }, async close() {} };
        }
        if (statement.includes('FROM information_schema.tables')) return Promise.resolve({ rows: available });
        if (statement.includes('FROM information_schema.columns')) {
          return Promise.resolve({ rows: [{ column_name: 'id', data_type: 'integer', is_nullable: 'NO', ordinal_position: 1 }] });
        }
        if (statement.includes('FROM information_schema.table_constraints')) return Promise.resolve({ rows: [{ column_name: 'id' }] });
        throw new Error('Unexpected query ' + statement);
      },
    };
  } });
}

test('Redshift reads distinct schema and table pairs containing dots', async () => {
  const source = sourceWithRelations();
  const { streams } = await source.discover(config);
  const catalog = { streams: streams.map((stream) => ({ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' })) };
  const records = [];
  for await (const message of source.read(config, catalog)) {
    if (message.type === 'RECORD') records.push([message.record.namespace, message.record.stream, message.record.data.id]);
  }
  assert.deepEqual(records, [['a.b', 'c', 1], ['a', 'b.c', 2]]);
});

test('Redshift rejects ambiguous dotted configuration names', async () => {
  const source = sourceWithRelations();
  await assert.rejects(source.discover({ ...config, table_names: ['a.b.c'] }), /ambiguous/u);
  await assert.rejects(source.discover({ ...config, cursor_fields: { 'a.b.c': 'id' } }), /ambiguous/u);
});

test('Redshift accepts a dotted name when it identifies one relation', async () => {
  const source = sourceWithRelations([relations[0]]);
  const { streams } = await source.discover({ ...config, table_names: ['a.b.c'], cursor_fields: { 'a.b.c': 'id' } });
  assert.equal(streams[0].namespace, 'a.b');
  assert.deepEqual(streams[0].default_cursor_field, ['id']);
});

test('Redshift preserves SUPER JSON numbers before emitting records', async () => {
  let value = '{"id":"9007199254740993","amount":1.2300}';
  const source = new RedshiftSource({ clientFactory(configuration) {
    assert.equal(configuration.types.getTypeParser(3802, 'text')('{"id":9007199254740993}'), '{"id":9007199254740993}');
    return {
      async connect() {}, async end() {},
      query(statement) {
        if (typeof statement !== 'string') {
          let read = false;
          return { async read() { if (read) return []; read = true; return [{ doc: value }]; }, async close() {} };
        }
        if (statement.includes('FROM information_schema.tables')) {
          return Promise.resolve({ rows: [{ table_schema: 'public', table_name: 'items', table_type: 'BASE TABLE' }] });
        }
        if (statement.includes('FROM information_schema.columns')) {
          return Promise.resolve({ rows: [{ column_name: 'doc', data_type: 'super', is_nullable: 'YES', ordinal_position: 1 }] });
        }
        throw new Error('Unexpected query ' + statement);
      },
    };
  } });
  const catalog = { streams: [{ stream: { name: 'items', namespace: 'public', json_schema: { type: 'object' } },
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
  const messages = [];
  for await (const message of source.read(config, catalog)) messages.push(message);
  assert.deepEqual(messages[0].record.data.doc, { id: '9007199254740993', amount: 1.23 });
  value = '{"id":9007199254740993}';
  const failed = [];
  await assert.rejects(async () => {
    for await (const message of source.read(config, catalog)) failed.push(message);
  }, /SUPER field doc.*number.*precision/iu);
  assert.deepEqual(failed, []);
});

test('Redshift source keeps dotted names separate on a PostgreSQL-compatible server', {
  skip: !process.env.AIRBYTE_TEST_POSTGRES_URL,
}, async () => {
  const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;
  const admin = new pg.Pool({ connectionString });
  const schema = 'ab_names_' + randomUUID().replaceAll('-', '');
  const dottedSchema = schema + '.x';
  const quote = (name) => '"' + name.replaceAll('"', '""') + '"';
  const source = new RedshiftSource({ clientFactory: () => new pg.Client({ connectionString }) });
  const settings = { ...config, schemas: [schema, dottedSchema] };
  try {
    await admin.query('CREATE SCHEMA ' + quote(schema));
    await admin.query('CREATE SCHEMA ' + quote(dottedSchema));
    await admin.query('CREATE TABLE ' + quote(schema) + '."x.y" (id integer PRIMARY KEY)');
    await admin.query('CREATE TABLE ' + quote(dottedSchema) + '."y" (id integer PRIMARY KEY)');
    await admin.query('INSERT INTO ' + quote(schema) + '."x.y" VALUES (1)');
    await admin.query('INSERT INTO ' + quote(dottedSchema) + '."y" VALUES (2)');
    const { streams } = await source.discover(settings);
    assert.equal(streams.length, 2);
    const catalog = { streams: streams.map((stream) => ({ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' })) };
    const rows = [];
    for await (const message of source.read(settings, catalog)) {
      if (message.type === 'RECORD') rows.push([message.record.namespace, message.record.stream, message.record.data.id]);
    }
    assert.deepEqual(rows.sort((a, b) => a[2] - b[2]), [[schema, 'x.y', 1], [dottedSchema, 'y', 2]]);
    await assert.rejects(source.discover({ ...settings, table_names: [schema + '.x.y'] }), /ambiguous/u);
  } finally {
    try {
      await admin.query('DROP SCHEMA IF EXISTS ' + quote(dottedSchema) + ' CASCADE');
      await admin.query('DROP SCHEMA IF EXISTS ' + quote(schema) + ' CASCADE');
    } finally { await admin.end(); }
  }
});
