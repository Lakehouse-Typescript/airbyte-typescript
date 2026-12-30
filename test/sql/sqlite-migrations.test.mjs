import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';

test('SQLite tolerates another connection adding a column during startup', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-migration-'));
  const path = join(directory, 'control.sqlite');
  let other;
  let store;
  const pragma = Database.prototype.pragma;
  let raced = false;
  try {
    store = new SqliteControlPlaneStore(path, 'a'.repeat(32));
    store.close();
    store = undefined;
    other = new Database(path);
    other.exec('ALTER TABLE jobs DROP COLUMN triggered_by');
    Database.prototype.pragma = function (statement, ...args) {
      const result = pragma.call(this, statement, ...args);
      if (statement === 'table_info(jobs)' && !raced && !result.some((column) => column.name === 'triggered_by')) {
        raced = true;
        other.exec("ALTER TABLE jobs ADD COLUMN triggered_by TEXT NOT NULL DEFAULT 'manual'");
      }
      return result;
    };
    store = new SqliteControlPlaneStore(path, 'a'.repeat(32));
    assert.equal(raced, true);
  } finally {
    Database.prototype.pragma = pragma;
    store?.close();
    other?.close();
    await rm(directory, { recursive: true, force: true });
  }
});
