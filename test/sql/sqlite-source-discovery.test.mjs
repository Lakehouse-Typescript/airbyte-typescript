import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import { SqliteSource } from '../../dist/connectors/sqlite.js';

test('SQLite discovers selected tables with their actual key and column constraints', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-discovery-'));
  const path = join(directory, 'source.db');
  const database = new Database(path);
  try {
    database.exec(`
      CREATE TABLE items (id INTEGER PRIMARY KEY, active BOOLEAN NOT NULL, data BLOB, value ANY,
        label TEXT GENERATED ALWAYS AS ('item-' || id) STORED);
      CREATE TABLE compound (region TEXT, id INTEGER, PRIMARY KEY (region, id)) WITHOUT ROWID;
      CREATE TABLE nullable_key (id INTEGER PRIMARY KEY DESC, value TEXT);
      INSERT INTO items (id, active, data, value) VALUES (1, 1, X'00FF', 42);
      CREATE VIEW item_view AS SELECT id FROM items;
    `);
    const source = new SqliteSource();
    const config = { path, table_names: ['items', 'compound', 'nullable_key'], cursor_fields: { items: 'id' } };
    const streams = source.discover(config).streams;
    assert.deepEqual(streams.map((stream) => stream.name), config.table_names);
    assert.deepEqual(streams[0].source_defined_primary_key, [['id']]);
    assert.deepEqual(streams[0].default_cursor_field, ['id']);
    assert.deepEqual(streams[0].json_schema.properties.active, { type: 'boolean' });
    assert.equal(streams[0].json_schema.properties.data.contentEncoding, 'base64');
    assert.deepEqual(streams[0].json_schema.properties.value.type, ['number', 'string', 'null']);
    assert.ok(streams[0].json_schema.properties.label);
    assert.deepEqual(streams[1].source_defined_primary_key, [['region'], ['id']]);
    assert.deepEqual(streams[2].source_defined_primary_key, []);
    const records = [];
    for await (const message of source.read(config, { streams: [{ stream: streams[0], sync_mode: 'incremental',
      destination_sync_mode: 'append' }] })) if (message.type === 'RECORD') records.push(message.record.data);
    assert.deepEqual(records, [{ id: 1, active: true, data: 'AP8=', value: 42, label: 'item-1' }]);
    for (const [changes, expected] of [
      [{ table_names: 'items' }, /table_names.*array/u],
      [{ table_names: ['item_view'] }, /was not found/u],
      [{ cursor_fields: { missing: 'id' } }, /unavailable table/u],
      [{ cursor_fields: { items: 'missing' } }, /cursor column.*not found/u],
      [{ cursor_fields: { items: 'active' } }, /text or numeric/u],
      [{ cursor_fields: { items: 'data' } }, /text or numeric/u],
    ]) assert.throws(() => source.discover({ path, ...changes }), expected);
  } finally {
    database.close();
    await rm(directory, { recursive: true, force: true });
  }
});
