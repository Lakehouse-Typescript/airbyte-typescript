import assert from 'node:assert/strict';
import { appendFile, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import { JsonlFileSource } from '../../dist/connectors/jsonl-file.js';
import { SqliteDestination, SqliteSource } from '../../dist/connectors/sqlite.js';
import { runLocalSync } from '../../dist/engine/sync.js';
import { FileStateStore } from '../../dist/state/file-state-store.js';

async function fixture(t) {
  const dir = await mkdtemp(join(tmpdir(), 'airbyte-open-fields-'));
  const sourceConfig = { path: join(dir, 'input.jsonl'), stream_name: 'orders', checkpoint_interval: 1 };
  const destinationConfig = { path: join(dir, 'output.db'), write_batch_size: 1 };
  const statePath = join(dir, 'state.json');
  const db = new Database(destinationConfig.path);
  t.after(async () => {
    db.close();
    await rm(dir, { recursive: true, force: true });
  });
  const append = (...rows) => appendFile(sourceConfig.path, rows.map((row) => JSON.stringify(row) + '\n').join(''));
  const sync = async (mode = 'append') => {
    const source = new JsonlFileSource();
    const stream = (await source.discover(sourceConfig)).streams[0];
    return runLocalSync({
      source, sourceConfig, destination: new SqliteDestination(), destinationConfig,
      stateStore: new FileStateStore(statePath),
      catalog: { streams: [{ stream, sync_mode: mode === 'overwrite' ? 'full_refresh' : 'incremental',
        destination_sync_mode: mode }] },
    });
  };
  return { append, sync, db, destinationConfig, state: () => new FileStateStore(statePath).load() };
}

const mixed = [
  { account: 12, amount: null, ref: 1.5 },
  { account: '00012', amount: 24.5, ref: '9007199254740993' },
  { account: '00013', amount: 15, ref: '9007199254740992' },
];

for (const mode of ['overwrite', 'append']) {
  test('JSONL to SQLite preserves dynamic field types and exact digits with ' + mode, async (t) => {
    const { append, sync, db, destinationConfig } = await fixture(t);
    await append(mixed[0]);
    assert.equal((await sync(mode)).recordsRead, 1);
    await append(...mixed.slice(1));
    assert.equal((await sync(mode)).recordsRead, mode === 'append' ? 2 : 3);
    assert.equal((await sync(mode)).recordsRead, mode === 'append' ? 0 : 3);
    assert.deepEqual(db.prepare('SELECT account, amount, ref FROM orders ORDER BY rowid').all(), mixed);
    assert.deepEqual(db.prepare('SELECT typeof(account), typeof(amount), typeof(ref) FROM orders ORDER BY rowid').raw().all(),
      [['integer', 'null', 'real'], ['text', 'real', 'text'], ['text', 'integer', 'text']]);

    const source = new SqliteSource();
    const stream = source.discover(destinationConfig).streams[0];
    const rows = [];
    for await (const message of source.read(destinationConfig, { streams: [{ stream, sync_mode: 'full_refresh' }] })) {
      if (message.type !== 'RECORD') continue;
      const { account, amount, ref } = message.record.data;
      rows.push({ account, amount, ref });
    }
    assert.deepEqual(rows, mixed);
  });
}

test('SQLite keeps earlier checkpoints when a legacy column would coerce a dynamic field', async (t) => {
  const { append, sync, db, state } = await fixture(t);
  db.exec('CREATE TABLE orders (ACCOUNT INTEGER, amount TEXT, ref REAL)');
  const first = { account: 12, amount: '24.50', ref: 1.5 };
  const second = { account: 'west', amount: null, ref: 'USD' };
  await append(first, second);
  await sync();
  const saved = await state();
  await append(mixed[1]);
  await assert.rejects(sync(), /orders.account would change the value type/u);
  assert.deepEqual(await state(), saved);
  const rows = () => db.prepare('SELECT account AS account, amount, ref FROM orders ORDER BY rowid').all();
  assert.deepEqual(rows(), [first, second]);
  await sync('overwrite');
  assert.deepEqual(rows(), [first, second, mixed[1]]);
});

test('SQLite checks each dynamic field against its existing affinity', async (t) => {
  const { append, sync, db } = await fixture(t);
  db.exec('CREATE TABLE orders (amount TEXT, ref ANY)');
  await append({ amount: 1.25, ref: '9007199254740993' });
  await assert.rejects(sync(), /orders.amount would change the value type/u);
  db.exec('ALTER TABLE orders DROP COLUMN amount');
  await assert.rejects(sync(), /orders.ref would change the value type/u);
  assert.equal(db.prepare('SELECT count(*) FROM orders').pluck().get(), 0);
});

test('numeric affinity uses SQLite parsing for dynamic text', async (t) => {
  const { db, destinationConfig } = await fixture(t);
  db.exec('CREATE TABLE orders (ref NUMERIC)');
  const stream = { name: 'orders', json_schema: { type: 'object', additionalProperties: true } };
  const entry = { stream, sync_mode: 'incremental', destination_sync_mode: 'append' };
  const write = async (ref) => {
    const messages = [{ type: 'RECORD', record: { stream: 'orders', data: { ref }, emitted_at: 1 } }];
    for await (const _ of new SqliteDestination().write(destinationConfig, { streams: [entry] }, messages)) {}
  };
  for (const value of ['9223372036854775807\0', '  +1.e-4', '1e10000', '1e-10000']) {
    await assert.rejects(write(value), /orders.ref would change/u);
  }
  for (const value of ['0x12', '1e', '12.50 USD']) await write(value);
  assert.deepEqual(db.prepare('SELECT ref FROM orders ORDER BY rowid').pluck().all(), ['0x12', '1e', '12.50 USD']);
});

test('staged refreshes preserve mixed values on STRICT targets and protect existing typed columns', async (t) => {
  const { db, destinationConfig } = await fixture(t);
  db.exec("CREATE TABLE orders (id INTEGER PRIMARY KEY, note TEXT) STRICT; INSERT INTO orders VALUES (1, 'old')");
  const stream = { name: 'orders', source_defined_primary_key: [['id']],
    json_schema: { type: 'object', properties: { id: { type: 'integer' }, amount: {} }, additionalProperties: true } };
  async function refresh(generation, rows) {
    const entry = { stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup',
      generation_id: generation, minimum_generation_id: generation };
    const messages = rows.map((data) => ({ type: 'RECORD', record: { stream: 'orders', data, emitted_at: 1 } }));
    messages.push({ type: 'STATE', state: { type: 'LEGACY', data: { generation } } });
    const states = [];
    for await (const state of new SqliteDestination().write(destinationConfig, { streams: [entry] }, messages)) {
      states.push(state);
    }
    assert.equal(states.length, 1);
  }
  await refresh(1, mixed.map((row, index) => ({ id: index + 1, ...row })));
  const rows = () => db.prepare('SELECT account, amount, ref FROM orders ORDER BY id').all();
  assert.deepEqual(rows(), mixed);
  assert.deepEqual(db.pragma('table_info(orders)').filter((c) => ['account', 'amount', 'ref'].includes(c.name))
    .map((c) => c.type), ['ANY', 'ANY', 'ANY']);
  await assert.rejects(refresh(2, [{ id: 1, amount: 30 }, { id: 2, note: 42 }]), /orders.note would change/u);
  assert.deepEqual(rows(), mixed);
  assert.equal(db.prepare("SELECT count(*) FROM sqlite_schema WHERE type='table'").pluck().get(), 1);
  await refresh(2, [{ id: 1, amount: '007' }, { id: 2, amount: 48, account: 13, ref: 2 }]);
  assert.deepEqual(rows(), [{ ...mixed[0], amount: '007' }, { account: 13, amount: 48, ref: 2 }]);
});

test('an open key keeps numeric and text identities separate for upserts and deletes', async (t) => {
  const { db, destinationConfig } = await fixture(t);
  const stream = { name: 'orders', source_defined_primary_key: [['id']], json_schema: { type: 'object',
    properties: { id: true, _ab_cdc_deleted_at: { type: ['string', 'null'] } } } };
  const entry = { stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup' };
  const write = async (...rows) => {
    const messages = rows.map((data) => ({ type: 'RECORD', record: { stream: 'orders', data, emitted_at: 1 } }));
    for await (const _ of new SqliteDestination().write(destinationConfig, { streams: [entry] }, messages)) {}
  };
  db.exec('CREATE TABLE orders (id INTEGER PRIMARY KEY); INSERT INTO orders VALUES (12)');
  const deletion = { id: '00012', _ab_cdc_deleted_at: '2026-01-01' };
  await assert.rejects(write(deletion), /orders.id would change/u);
  assert.deepEqual(db.prepare('SELECT id FROM orders').all(), [{ id: 12 }]);

  db.exec('DROP TABLE orders');
  await write({ id: 12, active: true }, { id: '00012', active: false });
  assert.deepEqual(db.prepare('SELECT id, active FROM orders ORDER BY id').safeIntegers().all(),
    [{ id: 12n, active: 1n }, { id: '00012', active: 0n }]);
  await write(deletion);
  assert.deepEqual(db.prepare('SELECT id FROM orders').all(), [{ id: 12 }]);
});
