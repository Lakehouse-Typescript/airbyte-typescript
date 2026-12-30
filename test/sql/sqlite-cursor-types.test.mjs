import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import { SqliteSource } from '../../dist/connectors/sqlite.js';

test('SQLite detects invalid cursor values hidden below the saved boundary', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-sqlite-cursor-'));
  const path = join(directory, 'source.db');
  const database = new Database(path);
  try {
    database.exec('CREATE TABLE items (id INTEGER PRIMARY KEY, cursor_value NUMERIC)');
    const insert = database.prepare('INSERT INTO items VALUES (?, ?)');
    insert.run(1, 'z');
    const source = new SqliteSource();
    const config = { path, cursor_fields: { items: 'cursor_value' } };
    const stream = source.discover(config).streams[0];
    const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
    const read = async (state, messages = []) => {
      for await (const message of source.read(config, catalog, state)) messages.push(message);
      return messages;
    };
    const first = await read();
    const textState = [first.at(-1).state];
    insert.run(2, 100);
    const resumed = [];
    await assert.rejects(read(textState, resumed), /cursor_value.*inconsistent.*reset/iu);
    assert.deepEqual(resumed, []);

    database.exec('DELETE FROM items');
    insert.run(1, 4);
    const numericState = [(await read()).at(-1).state];
    database.exec('INSERT INTO items VALUES (2, -1e999)');
    await assert.rejects(read(numericState), /cursor_value.*non-finite.*reset/iu);

    database.exec('DELETE FROM items WHERE id = 2');
    insert.run(3, 4.5);
    const valid = await read(numericState);
    assert.deepEqual(valid.filter((message) => message.type === 'RECORD').map((message) => message.record.data.id), [1, 3]);
    assert.equal(valid.at(-1).state.stream.stream_state.cursor_value, 4.5);
  } finally {
    database.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test('SQLite checks and reads the same snapshot while a writer adds a mixed cursor', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-sqlite-snapshot-'));
  const path = join(directory, 'source.db');
  const database = new Database(path);
  try {
    database.pragma('journal_mode = WAL');
    database.exec("CREATE TABLE items (id INTEGER PRIMARY KEY, cursor_value NUMERIC);"
      + " INSERT INTO items VALUES (1, 'a'), (2, 'z')");
    const source = new SqliteSource();
    const config = { path, cursor_fields: { items: 'cursor_value' } };
    const stream = source.discover(config).streams[0];
    const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
    const initial = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' },
      stream_state: { cursor_value: 'a' } } };
    const reader = source.read(config, catalog, [initial]);
    assert.equal((await reader.next()).value.record.data.id, 1);
    database.exec('INSERT INTO items VALUES (3, 100)');
    const remaining = [];
    for await (const message of reader) remaining.push(message);
    assert.deepEqual(remaining.filter((message) => message.type === 'RECORD').map((message) => message.record.data.id), [2]);
    await assert.rejects(async () => {
      for await (const _ of source.read(config, catalog, [remaining.at(-1).state])) {}
    }, /cursor_value.*inconsistent.*reset/iu);
  } finally {
    database.close();
    await rm(directory, { recursive: true, force: true });
  }
});
