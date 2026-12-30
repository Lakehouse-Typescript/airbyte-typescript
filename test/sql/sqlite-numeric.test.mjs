import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import { SqliteDestination, SqliteSource } from '../../dist/connectors/sqlite.js';
import { runLocalSync } from '../../dist/engine/sync.js';

async function fixture(t, keyType = 'NUMERIC') {
  const dir = await mkdtemp(join(tmpdir(), 'airbyte-sqlite-numeric-'));
  const sourceConfig = { path: join(dir, 'input.db'), cursor_fields: { items: 'id' } };
  const destinationConfig = { path: join(dir, 'output.db'), write_batch_size: 1 };
  const input = new Database(sourceConfig.path);
  const output = new Database(destinationConfig.path);
  t.after(async () => {
    input.close();
    output.close();
    await rm(dir, { recursive: true, force: true });
  });
  input.exec(`CREATE TABLE items (id ${keyType} PRIMARY KEY NOT NULL, amount DECIMAL(22, 3), label TEXT)`);
  const source = new SqliteSource();
  const stream = source.discover(sourceConfig).streams[0];
  const state = { saved: undefined };
  const sync = (entry = {}) => runLocalSync({
    source, destination: new SqliteDestination(), sourceConfig, destinationConfig,
    catalog: { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup', ...entry }] },
    stateStore: { load: async () => state.saved, save: async (next) => { state.saved = structuredClone(next); } },
  });
  const rows = () => output.prepare('SELECT id, amount, label FROM items ORDER BY label').safeIntegers().all();
  return { input, output, stream, state, sync, rows };
}

for (const keyType of ['NUMERIC', 'numeric (20, 0)', 'DECIMAL(20,0)', 'NUMBER(20)']) {
  test(`SQLite ${keyType} preserves adjacent 64-bit keys across deduplication and resume`, async (t) => {
    const { input, stream, state, sync, rows } = await fixture(t, keyType);
    assert.deepEqual(stream.json_schema.properties.id.type, ['number', 'string']);
    assert.deepEqual(stream.json_schema.properties.amount.type, ['number', 'string', 'null']);
    input.exec(`INSERT INTO items VALUES
      (1, 42, 'a'), (2.5, -1.125, 'b'),
      (9007199254740992, -9223372036854775808, 'c'), (9007199254740993, 3.75, 'd')`);
    assert.equal((await sync()).recordsRead, 4);
    assert.deepEqual(state.saved[0].stream.stream_state.id, { sqlite_integer: '9007199254740993' });
    input.exec(`UPDATE items SET amount = 2.125 WHERE id = 9007199254740993;
      INSERT INTO items VALUES (9223372036854775807, NULL, 'e')`);
    assert.equal((await sync()).recordsRead, 2);
    assert.deepEqual(state.saved[0].stream.stream_state.id, { sqlite_integer: '9223372036854775807' });
    assert.equal((await sync()).recordsRead, 1);
    assert.deepEqual(rows(), [
      { id: 1n, amount: 42n, label: 'a' },
      { id: 2.5, amount: -1.125, label: 'b' },
      { id: '9007199254740992', amount: '-9223372036854775808', label: 'c' },
      { id: '9007199254740993', amount: 2.125, label: 'd' },
      { id: '9223372036854775807', amount: null, label: 'e' },
    ]);
  });
}

test('SQLite respects higher-priority affinity markers in compound declarations', async (t) => {
  const { input } = await fixture(t);
  input.exec(`CREATE TABLE kinds (
    a NUMERIC INTEGER NOT NULL, b NUMERIC TEXT NOT NULL, c DECIMAL BLOB NOT NULL,
    d NUMERIC REAL NOT NULL, e DOUBLE PRECISION NOT NULL, f BOOLEAN NOT NULL)`);
  const stream = new SqliteSource().discover({ path: input.name, table_names: ['kinds'] }).streams[0];
  assert.deepEqual({ ...stream.json_schema.properties }, {
    a: { type: ['integer', 'string'] }, b: { type: 'string' }, c: { type: 'string', contentEncoding: 'base64' },
    d: { type: 'number' }, e: { type: 'number' }, f: { type: 'boolean' },
  });
});

test('SQLite stages exact keys and adds a numeric column to a STRICT table', async (t) => {
  const { input, output, sync, rows } = await fixture(t);
  input.exec("INSERT INTO items VALUES (9007199254740992, 1.5, 'a'), (9007199254740993, 9007199254740993, 'b')");
  output.exec("CREATE TABLE items (id ANY PRIMARY KEY, label TEXT) STRICT; INSERT INTO items VALUES (0, 'old')");
  await sync({ generation_id: 1, minimum_generation_id: 1 });
  assert.equal(output.pragma('table_info(items)').find((c) => c.name === 'amount').type, 'ANY');
  assert.deepEqual(rows(), [
    { id: '9007199254740992', amount: 1.5, label: 'a' },
    { id: '9007199254740993', amount: '9007199254740993', label: 'b' },
  ]);
});

test('SQLite protects existing REAL targets and saved progress until a full replacement', async (t) => {
  const { input, output, state, sync, rows } = await fixture(t);
  input.exec("INSERT INTO items VALUES (9007199254740992, 1.5, 'a'), (9007199254740993, 2, 'b')");
  output.exec("CREATE TABLE items (id REAL, amount TEXT, label TEXT); INSERT INTO items VALUES (3, '1', 'old')");
  const saved = [{ type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { id: 3 } } }];
  state.saved = structuredClone(saved);
  for (const entry of [{}, { generation_id: 1, minimum_generation_id: 1 }]) {
    await assert.rejects(sync(entry), /items\.id needs an untyped column or STRICT ANY/u);
    assert.deepEqual(rows(), [{ id: 3, amount: '1', label: 'old' }]);
    assert.deepEqual(state.saved, saved);
  }
  await sync({ sync_mode: 'full_refresh' });
  assert.deepEqual(rows(), [
    { id: '9007199254740992', amount: 1.5, label: 'a' },
    { id: '9007199254740993', amount: 2n, label: 'b' },
  ]);
});

test('a saved number-only SQLite catalog stops at an exact integer outside the safe range', async (t) => {
  const { input, stream, state, sync, rows } = await fixture(t);
  stream.json_schema.properties.id.type = 'number';
  input.exec("INSERT INTO items VALUES (1, 0.25, 'a')");
  await sync();
  const saved = structuredClone(state.saved);
  input.exec("INSERT INTO items VALUES (9007199254740993, 2, 'b')");
  await assert.rejects(sync(), /items\.id.*rediscover/iu);
  assert.deepEqual(rows(), [{ id: 1, amount: 0.25, label: 'a' }]);
  assert.deepEqual(state.saved, saved);
});
