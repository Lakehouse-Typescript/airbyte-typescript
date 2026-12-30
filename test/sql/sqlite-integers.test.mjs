import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import { SqliteDestination, SqliteSource } from '../../dist/connectors/sqlite.js';
import { runLocalSync } from '../../dist/engine/sync.js';

test('preserves 64-bit SQLite integers and resumes at an exact cursor', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-integers-'));
  const sourcePath = join(directory, 'source.db');
  const targetPath = join(directory, 'target.db');
  const input = new Database(sourcePath);
  try {
    input.exec('CREATE TABLE items (id INTEGER PRIMARY KEY, cursor INTEGER NOT NULL, enabled BOOLEAN NOT NULL)');
    const insert = input.prepare('INSERT INTO items VALUES (?, ?, ?)');
    insert.run(1n, 9007199254740992n, 1n);
    insert.run(9007199254740993n, 9007199254740993n, 0n);
    const source = new SqliteSource();
    const sourceConfig = { path: sourcePath, cursor_fields: { items: 'cursor' } };
    const stream = source.discover(sourceConfig).streams[0];
    assert.deepEqual(stream.json_schema.properties.id.type, ['integer', 'string']);
    const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup' }] };
    let state;
    const options = { source, destination: new SqliteDestination(), sourceConfig,
      destinationConfig: { path: targetPath }, catalog,
      stateStore: { load: async () => state, save: async (next) => { state = structuredClone(next); } } };
    const first = await runLocalSync(options);
    assert.equal(first.recordsRead, 2);
    assert.deepEqual(state[0].stream.stream_state.cursor, { sqlite_integer: '9007199254740993' });

    insert.run(9007199254740994n, 9007199254740994n, 1n);
    const second = await runLocalSync(options);
    assert.equal(second.recordsRead, 2);
    assert.deepEqual(state[0].stream.stream_state.cursor, { sqlite_integer: '9007199254740994' });
    const target = new Database(targetPath);
    try {
      const rows = target.prepare('SELECT id, cursor, enabled FROM items ORDER BY id').safeIntegers().all();
      assert.deepEqual(rows, [
        { id: 1n, cursor: 9007199254740992n, enabled: 1n },
        { id: 9007199254740993n, cursor: 9007199254740993n, enabled: 0n },
        { id: 9007199254740994n, cursor: 9007199254740994n, enabled: 1n },
      ]);
    } finally {
      target.close();
    }
  } finally {
    input.close();
    await rm(directory, { recursive: true, force: true });
  }
});
