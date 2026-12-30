import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import { CsvFileDestination } from '../../dist/connectors/csv-file.js';
import { JsonlFileDestination } from '../../dist/connectors/jsonl-file.js';
import { SqliteDestination } from '../../dist/connectors/sqlite.js';

async function* reusedMessages() {
  const record = { type: 'RECORD', record: { stream: 'items', data: { id: 0 }, emitted_at: 1 } };
  const checkpoint = { type: 'STATE', state: { type: 'STREAM', stream: {
    stream_descriptor: { name: 'items' }, stream_state: { offset: 0 },
  } } };
  for (const id of [1, 2]) {
    record.record.data.id = id;
    yield record;
  }
  for (const offset of [1, 2]) {
    checkpoint.state.stream.stream_state.offset = offset;
    yield checkpoint;
  }
  record.record.data.id = 999;
  checkpoint.state.stream.stream_state.offset = 999;
}

for (const fixture of [
  { name: 'SQLite append', destination: new SqliteDestination(), mode: 'append', kind: 'sqlite' },
  { name: 'SQLite overwrite', destination: new SqliteDestination(), mode: 'overwrite', kind: 'sqlite' },
  { name: 'CSV overwrite', destination: new CsvFileDestination(), mode: 'overwrite', kind: 'csv' },
  { name: 'JSONL append', destination: new JsonlFileDestination(), mode: 'append', kind: 'jsonl' },
]) test(`${fixture.name} preserves reused records and checkpoints`, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-destination-snapshots-'));
  const path = join(directory, 'output');
  const catalog = { streams: [{ stream: { name: 'items', json_schema: { type: 'object',
    properties: { id: { type: 'integer' } } } }, sync_mode: 'full_refresh', destination_sync_mode: fixture.mode }] };
  try {
    const states = [];
    for await (const state of fixture.destination.write({ path, ...(fixture.kind === 'sqlite' ? { write_batch_size: 10 } : {}) },
      catalog, reusedMessages())) states.push(state);
    assert.deepEqual(states.map((state) => state.stream.stream_state.offset), [1, 2]);
    if (fixture.kind === 'sqlite') {
      const db = new Database(path, { readonly: true });
      try { assert.deepEqual(db.prepare('SELECT id FROM items ORDER BY rowid').all(), [{ id: 1 }, { id: 2 }]); }
      finally { db.close(); }
    } else if (fixture.kind === 'csv') {
      assert.equal(await readFile(path, 'utf8'), 'id\r\n1\r\n2\r\n');
    } else {
      const records = (await readFile(path, 'utf8')).trim().split('\n').map((line) => JSON.parse(line));
      assert.deepEqual(records.map((record) => record.data.id), [1, 2]);
    }
  } finally { await rm(directory, { recursive: true, force: true }); }
});
