import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import { SqliteDestination } from '../../dist/connectors/sqlite.js';

function stream(name, properties = { id: { type: 'integer' } }, extra = {}) {
  return { stream: { name, json_schema: { type: 'object', properties }, supported_sync_modes: ['full_refresh'] },
    sync_mode: 'full_refresh', destination_sync_mode: 'append', ...extra };
}

async function* records(...messages) { yield* messages; }
async function consume(messages) { for await (const _ of messages) {} }

test('rejects colliding SQLite targets before writing or clearing', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-targets-'));
  const path = join(directory, 'target.db');
  const db = new Database(path);
  try {
    db.exec('CREATE TABLE Items (id INTEGER); INSERT INTO Items VALUES (1)');
    const destination = new SqliteDestination();
    const catalog = { streams: [stream('Items'), stream('items')] };
    await assert.rejects(consume(destination.write({ path }, catalog, records())), /Multiple configured streams/);
    await assert.rejects(destination.clear({ path }, catalog), /Multiple configured streams/);
    assert.deepEqual(db.prepare('SELECT * FROM Items').all(), [{ id: 1 }]);
    await destination.clear({ path }, { streams: [stream('items')] });
    assert.deepEqual(db.prepare('SELECT * FROM Items').all(), []);
  } finally {
    db.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test('reuses existing columns with different ASCII casing and rejects ambiguous schemas', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-columns-'));
  const path = join(directory, 'target.db');
  const db = new Database(path);
  try {
    db.exec('CREATE TABLE Items (ID INTEGER)');
    const destination = new SqliteDestination();
    await consume(destination.write({ path }, { streams: [stream('items')] }, records(
      { type: 'RECORD', record: { stream: 'items', data: { id: 7 }, emitted_at: 1 } },
    )));
    assert.deepEqual(db.prepare('SELECT ID AS id FROM Items').all(), [{ id: 7 }]);
    const ambiguous = stream('other', { id: { type: 'integer' }, ID: { type: 'integer' } });
    await assert.rejects(consume(destination.write({ path }, { streams: [ambiguous] }, records())),
      /conflicting columns/);
    assert.equal(db.prepare("SELECT count(*) AS n FROM sqlite_schema WHERE name = 'other'").get().n, 0);
  } finally {
    db.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test('keeps distinct non-ASCII SQLite identifiers separate', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-unicode-'));
  const path = join(directory, 'target.db');
  try {
    await consume(new SqliteDestination().write({ path }, { streams: [stream('Å'), stream('å')] }, records()));
    const db = new Database(path);
    try {
      assert.deepEqual(db.prepare("SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name").all(),
        [{ name: 'Å' }, { name: 'å' }]);
    } finally {
      db.close();
    }
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('writes fields allowed by an open stream schema', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-open-schema-'));
  const path = join(directory, 'target.db');
  try {
    const catalog = { streams: [stream('items')] };
    await consume(new SqliteDestination().write({ path }, catalog, records(
      { type: 'RECORD', record: { stream: 'items', data: { id: 1, extra: 'retained' }, emitted_at: 1 } },
    )));
    const db = new Database(path, { readonly: true });
    try { assert.deepEqual(db.prepare('SELECT id, extra FROM items').all(), [{ id: 1, extra: 'retained' }]); }
    finally { db.close(); }
  } finally { await rm(directory, { recursive: true, force: true }); }
});
