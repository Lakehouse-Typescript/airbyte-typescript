import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import { SqliteDestination } from '../../dist/connectors/sqlite.js';

const deleted = { _ab_cdc_deleted_at: { type: ['string', 'null'] } };
const truncate = { _ab_cdc_truncate: { type: 'boolean' } };
const checkpoint = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { offset: 7 } } };

async function fixture(t, markers = {}, batchSize = 1) {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-sqlite-cdc-'));
  const path = join(directory, 'destination.db');
  const db = new Database(path);
  t.after(async () => {
    db.close();
    await rm(directory, { recursive: true, force: true });
  });
  const stream = { name: 'items', source_defined_primary_key: [['tenant'], ['id']],
    json_schema: { type: 'object', additionalProperties: true, properties: {
      tenant: { type: 'string' }, id: { type: 'integer' }, value: { type: 'string' },
      detail: { type: ['null', 'string'] }, ...markers,
    } } };
  const write = async (rows, generation = 0, fail = false) => {
    const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup',
      generation_id: generation, minimum_generation_id: generation }] };
    async function* messages() {
      for (const data of rows) yield { type: 'RECORD', record: { stream: 'items', data, emitted_at: 1 } };
      yield { type: 'STATE', state: checkpoint };
      if (fail) throw new Error('interrupted refresh');
    }
    const states = [];
    for await (const state of new SqliteDestination().write({ path, write_batch_size: batchSize }, catalog, messages())) {
      assert.equal(fail, false, 'acknowledged an interrupted refresh');
      states.push(state);
    }
    assert.deepEqual(states, [checkpoint]);
  };
  return { db, write, read: (columns) => db.prepare(`SELECT ${columns} FROM items ORDER BY tenant, id`).all() };
}

test('SQLite stores undeclared CDC markers as ordinary data in an open stream', async (t) => {
  const { write, read } = await fixture(t);
  for (const generation of [0, 1]) {
    await write([
      { tenant: 'a', id: 1, value: 'keep' },
      { tenant: 'a', id: 2, _ab_cdc_truncate: true },
      { tenant: 'b', id: 2, _ab_cdc_deleted_at: 'marker' },
    ], generation);
    assert.deepEqual(read('tenant, id, value, _ab_cdc_truncate, _ab_cdc_deleted_at'), [
      { tenant: 'a', id: 1, value: 'keep', _ab_cdc_truncate: null, _ab_cdc_deleted_at: null },
      { tenant: 'a', id: 2, value: null, _ab_cdc_truncate: 1, _ab_cdc_deleted_at: null },
      { tenant: 'b', id: 2, value: null, _ab_cdc_truncate: null, _ab_cdc_deleted_at: 'marker' },
    ]);
  }
});

for (const markers of [truncate, deleted, { ...truncate, ...deleted }]) {
  test(`SQLite applies truncation with ${Object.keys(markers).join(' and ')}`, async (t) => {
    const { write, read } = await fixture(t, markers);
    for (const generation of [0, 1]) {
      await write([
        { tenant: 'a', id: 1, value: 'before', detail: 'discard' },
        { _ab_cdc_truncate: true },
        { tenant: 'a', id: 1, value: 'after' },
      ], generation);
      assert.deepEqual(read('id, value, detail'), [{ id: 1, value: 'after', detail: null }]);
    }
  });
}

for (const batchSize of [1, 100]) {
  test(`SQLite preserves open-schema values when other keys add fields later in a refresh, batch size ${batchSize}`, async (t) => {
    const { write, read } = await fixture(t, {}, batchSize);
    const row = { tenant: 'a', id: 1, value: 'first', detail: 'first' };
    await write([{ ...row, extra: 'earlier', _ab_cdc_truncate: true, _ab_cdc_deleted_at: 'earlier' }]);
    await write([
      { ...row, value: 'updated' },
      { ...row, id: 2, extra: 'later', _ab_cdc_truncate: false, _ab_cdc_deleted_at: 'later' },
    ], 1);
    assert.deepEqual(read('id, value, extra, _ab_cdc_truncate, _ab_cdc_deleted_at'), [
      { id: 1, value: 'updated', extra: 'earlier', _ab_cdc_truncate: 1, _ab_cdc_deleted_at: 'earlier' },
      { id: 2, value: 'first', extra: 'later', _ab_cdc_truncate: 0, _ab_cdc_deleted_at: 'later' },
    ]);
  });

  test(`SQLite reinsertions after CDC deletes start fresh across generations with batch size ${batchSize}`, async (t) => {
    const { db, write, read } = await fixture(t, deleted, batchSize);
    const key = { tenant: 'a', id: 1 };
    const original = [
      { ...key, value: 'old', detail: 'old detail', dynamic: 'original' },
      { tenant: 'b', id: 1, value: 'untouched', detail: 'keep', dynamic: 'also keep' },
      { tenant: 'b', id: 2, value: 'delete' },
    ];
    const changes = [
      { ...key, detail: 'intermediate' },
      { ...key, _ab_cdc_deleted_at: 'first', detail: 'before image' },
      { ...key, _ab_cdc_deleted_at: 'second' },
      { ...key, value: 'fresh' },
      { tenant: 'b', id: 1, value: 'changed' },
      { tenant: 'b', id: 2, _ab_cdc_deleted_at: 'deleted' },
    ];
    const columns = 'tenant, id, value, detail, dynamic, _ab_cdc_deleted_at';
    const expected = [
      { ...key, value: 'fresh', detail: null, dynamic: null, _ab_cdc_deleted_at: null },
      { tenant: 'b', id: 1, value: 'changed', detail: 'keep', dynamic: 'also keep', _ab_cdc_deleted_at: null },
    ];
    for (const generation of [0, 1, 2]) {
      await write(original, Math.max(0, generation - 1));
      if (generation) {
        const before = read('*');
        await assert.rejects(write(changes, generation, true), /interrupted refresh/);
        assert.deepEqual(read('*'), before);
        assert.deepEqual(db.prepare("SELECT name FROM sqlite_schema WHERE type='table'").all(), [{ name: 'items' }]);
      }
      await write(changes, generation);
      assert.deepEqual(read(columns), expected);
    }
  });
}

test('SQLite rolls back staged deletes if publishing a replacement fails', async (t) => {
  const { db, write, read } = await fixture(t, deleted);
  const key = { tenant: 'a', id: 1 };
  await write([{ ...key, value: 'old', detail: 'preserved' }]);
  db.exec(`CREATE TRIGGER fail_publish BEFORE INSERT ON items
    WHEN NEW.value = 'fresh' BEGIN SELECT RAISE(ABORT, 'publish failed'); END`);
  const changes = [{ ...key, _ab_cdc_deleted_at: 'deleted' }, { ...key, value: 'fresh' }];
  await assert.rejects(write(changes, 1), /publish failed/);
  assert.deepEqual(read('value, detail'), [{ value: 'old', detail: 'preserved' }]);
  db.exec('DROP TRIGGER fail_publish');
  await write(changes, 1);
  assert.deepEqual(read('value, detail'), [{ value: 'fresh', detail: null }]);
});
