import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import { SqliteDestination, SqliteSource } from '../../dist/connectors/sqlite.js';

const stream = { name: 'items', source_defined_primary_key: [['id']], json_schema: { type: 'object', properties: {
  id: { type: 'integer' }, value: { type: 'string' }, nullable: { type: ['integer', 'null'] },
  nested: { type: 'object' },
} } };
const configured = { stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup' };

test('SQLite validates destination keys and settings before accepting records', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-sqlite-validation-'));
  const path = join(directory, 'target.db');
  async function write(entry, records = [], config = { path }) {
    async function* messages() {
      for (const data of records) yield { type: 'RECORD', record: { stream: 'items', data, emitted_at: 1 } };
    }
    for await (const _ of new SqliteDestination().write(config, { streams: [entry] }, messages())) {}
  }
  try {
    for (const [changes, error] of [
      [{ destination_sync_mode: 'update' }, /does not support/u],
      [{ primary_key: [['id', 'part']] }, /top-level/u],
      [{ primary_key: [['missing']] }, /not present/u],
      [{ primary_key: [['nullable']] }, /nullable/u],
      [{ primary_key: [['nested']] }, /scalar/u],
      [{ primary_key: [['id'], ['id']] }, /more than once/u],
      [{ generation_id: 1, minimum_generation_id: 2 }, /cannot exceed/u],
      [{ stream: { ...stream, source_defined_primary_key: [] } }, /requires a primary key/u],
      [{ destination_object_name: 'sqlite_reserved' }, /reserved or empty/u],
    ]) await assert.rejects(write({ ...configured, ...changes }), error);
    await assert.rejects(write(configured, [], { path, write_batch_size: 0 }), /positive integer/u);
    await assert.rejects(write(configured, [{ id: null }]), /missing primary key/u);
    await assert.rejects(write(configured, [{ value: 'missing' }]), /missing primary key/u);
    await assert.rejects(write(configured, [{ id: 1, _AIRBYTE_GENERATION_ID: 2 }]), /reserved column/u);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('SQLite reports source configuration and cursor failures', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-sqlite-read-validation-'));
  const path = join(directory, 'source.db');
  const db = new Database(path);
  try {
    db.exec("CREATE TABLE items (id INTEGER PRIMARY KEY, cursor); INSERT INTO items VALUES (1, 1), (2, 'z')");
    const source = new SqliteSource();
    assert.equal(source.check({ path }).status, 'SUCCEEDED');
    assert.match(source.check({ path: ':memory:' }).message, /persistent/u);
    assert.match(source.check({ path: join(directory, 'missing.db') }).message, /could not be opened/u);
    const config = { path, cursor_fields: { items: 'cursor' } };
    const discovered = source.discover(config).streams[0];
    async function read(settings, entry, state) {
      const messages = [];
      for await (const message of source.read(settings, { streams: [entry] }, state)) messages.push(message);
      return messages;
    }
    const entry = { ...configured, stream: discovered };
    await assert.rejects(read(config, { ...entry, stream: { ...discovered, name: 'missing' } }), /not available/u);
    await assert.rejects(read({ path }, entry), /requires a configured cursor_fields/u);
    await assert.rejects(read(config, { ...entry, cursor_field: ['id'] }), /must use its configured cursor/u);
    await assert.rejects(read(config, entry), /consistent type/u);
    db.exec('DELETE FROM items; INSERT INTO items VALUES (1, NULL)');
    await assert.rejects(read(config, entry), /non-null/u);
    const state = [{ type: 'STREAM', stream: { stream_descriptor: { name: 'items' },
      stream_state: { cursor: { sqlite_integer: '9223372036854775808' } } } }];
    await assert.rejects(read(config, entry, state), /non-null/u);
    for (const cursor_fields of [[], { items: '' }, { '': 'id' }]) {
      assert.throws(() => source.discover({ path, cursor_fields }), /cursor_fields/u);
    }
  } finally { db.close(); await rm(directory, { recursive: true, force: true }); }
});
