import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import { SqliteDestination } from '../../dist/connectors/sqlite.js';

const catalog = { streams: [{ stream: { name: 'items', source_defined_primary_key: [['id']],
  json_schema: { type: 'object', properties: { id: { type: 'integer' }, value: { type: 'string' } } } },
sync_mode: 'incremental', destination_sync_mode: 'append_dedup' }] };

async function withDatabase(setup, run) {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-sqlite-indexes-'));
  const path = join(directory, 'target.db');
  const db = new Database(path);
  try {
    db.exec('CREATE TABLE items (id INTEGER, value TEXT); ' + setup);
    const write = async (...rows) => {
      async function* messages() {
        for (const data of rows) yield { type: 'RECORD', record: { stream: 'items', data, emitted_at: 1 } };
        yield { type: 'STATE', state: { type: 'LEGACY', data: { done: true } } };
      }
      const states = [];
      for await (const state of new SqliteDestination().write({ path }, catalog, messages())) states.push(state);
      return states;
    };
    await run({ db, write, rows: () => db.prepare('SELECT id, value FROM items ORDER BY rowid').all(),
      indexes: () => db.pragma('index_list(items)').map((index) => index.name).sort() });
  } finally {
    db.close();
    await rm(directory, { recursive: true, force: true });
  }
}

test('SQLite reuses a matching unique index and replaces an outdated managed index', async () => {
  for (const [index, expected] of [
    ['CREATE UNIQUE INDEX custom_id ON items (ID)', 'custom_id'],
    ['CREATE UNIQUE INDEX airbyte_pk_old ON items (value)', undefined],
  ]) {
    await withDatabase(index + "; INSERT INTO items VALUES (1, 'original')", async ({ write, rows, indexes }) => {
      const states = await write({ id: 1, value: 'updated' }, { id: 2, value: 'second' });
      assert.equal(states.length, 1);
      assert.deepEqual(rows(), [{ id: 1, value: 'updated' }, { id: 2, value: 'second' }]);
      assert.equal(indexes().length, 1);
      if (expected) assert.deepEqual(indexes(), [expected]);
      else assert.match(indexes()[0], /^airbyte_pk_[0-9a-f]{16}$/u);
    });
  }
});

test('SQLite rejects conflicting unique indexes and invalid existing keys without changing data', async () => {
  for (const [setup, error, expectedIndexes, expectedRows] of [
    ["CREATE UNIQUE INDEX custom_value ON items (value); INSERT INTO items VALUES (1, 'a')",
      /unique index custom_value/u, ['custom_value'], [{ id: 1, value: 'a' }]],
    ["CREATE UNIQUE INDEX partial_id ON items (id) WHERE id > 0; INSERT INTO items VALUES (1, 'a')",
      /unique index partial_id/u, ['partial_id'], [{ id: 1, value: 'a' }]],
    ["CREATE UNIQUE INDEX expression_value ON items (lower(value)); INSERT INTO items VALUES (1, 'a')",
      /unique index expression_value/u, ['expression_value'], [{ id: 1, value: 'a' }]],
    ["INSERT INTO items VALUES (NULL, 'a')", /null primary key/u, [], [{ id: null, value: 'a' }]],
    ["INSERT INTO items VALUES (1, 'a'), (1, 'b')", /duplicate primary keys/u, [],
      [{ id: 1, value: 'a' }, { id: 1, value: 'b' }]],
  ]) {
    await withDatabase(setup, async ({ write, rows, indexes }) => {
      await assert.rejects(write({ id: 2, value: 'new' }), error);
      assert.deepEqual(rows(), expectedRows);
      assert.deepEqual(indexes(), expectedIndexes);
    });
  }
});

test('SQLite retains managed indexes when existing keys fail validation', async () => {
  await withDatabase("CREATE UNIQUE INDEX airbyte_pk_old ON items (value); INSERT INTO items VALUES (NULL, 'a')",
    async ({ write, rows, indexes }) => {
      await assert.rejects(write(), /null primary key/u);
      assert.deepEqual(rows(), [{ id: null, value: 'a' }]);
      assert.deepEqual(indexes(), ['airbyte_pk_old']);
    });
});

test('SQLite detects a generated index name already used by another table', async () => {
  const index = 'airbyte_pk_' + createHash('sha256').update(JSON.stringify(['items', ['id']])).digest('hex').slice(0, 16);
  await withDatabase(`CREATE TABLE other (value TEXT); CREATE INDEX ${index} ON other (value);
    CREATE UNIQUE INDEX airbyte_pk_old ON items (value); INSERT INTO items VALUES (1, 'a')`,
  async ({ db, write, rows, indexes }) => {
    await assert.rejects(write(), /index .*already in use/u);
    assert.deepEqual(rows(), [{ id: 1, value: 'a' }]);
    assert.deepEqual(indexes(), ['airbyte_pk_old']);
    assert.equal(db.pragma('index_list(other)')[0].name, index);
  });
});
