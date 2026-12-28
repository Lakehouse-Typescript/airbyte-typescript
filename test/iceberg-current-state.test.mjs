import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { RestCatalog } from 'iceberg-typescript/rest';
import { LocalTable } from 'iceberg-typescript/table';
import { S3DataLakeDestination } from '../dist/connectors/s3-data-lake-destination.js';

const config = {
  catalog_type: { type: 'REST', catalog_uri: 'https://catalog.example.com' },
  s3_bucket_name: 'orders', s3_bucket_region: 'eu-central-1', warehouse_location: 's3://orders/warehouse',
  aws_authentication: { method: 'access_key', access_key_id: 'example', secret_access_key: 'example' },
  normalize_column_names: true, cdc_mode: 'current_state',
};
const stream = {
  name: 'orders', source_defined_primary_key: [['Shop'], ['ID']],
  json_schema: { type: 'object', required: ['Shop', 'ID'], properties: {
    Shop: { type: 'string' }, ID: { type: 'integer' },
    Note: { type: ['null', 'string'] }, Amount: { type: ['null', 'integer'] },
    _ab_cdc_deleted_at: { type: ['null', 'string'], format: 'date-time' },
    _ab_cdc_truncate: { type: 'boolean' },
  } },
};
const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup' }] };
const record = (data) => ({ type: 'RECORD', record: { stream: 'orders', emitted_at: 1, data } });
const state = { type: 'STATE', state: { type: 'STREAM', stream: {
  stream_descriptor: { name: 'orders' }, stream_state: { cursor: 10 },
} } };
const a = { Shop: 'a', ID: 1 };
const b = { Shop: 'b', ID: 1 };
const remove = (key) => record({ ...key, _ab_cdc_deleted_at: '2026-01-03T00:00:00Z' });
const truncate = record({ _ab_cdc_truncate: true });

// Only replace the REST transport. Iceberg creates, commits, reopens and scans real local files.
async function fixture(t) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-cdc-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  let exists = false;
  const open = () => LocalTable.open(directory);
  t.mock.method(RestCatalog, 'connect', async () => ({
    namespaceExists: async () => true,
    tableExists: async () => exists,
    loadTable: open,
    async createTable(_id, schema) {
      const table = await LocalTable.create(directory, schema);
      exists = true;
      return table;
    },
  }));
  return {
    write: (messages, settings = config, plan = catalog) =>
      Array.fromAsync(new S3DataLakeDestination().write(settings, plan, messages)),
    read: async () => (await Array.fromAsync((await open()).scan())).sort((x, y) => x.shop.localeCompare(y.shop)),
    open,
  };
}

test('Iceberg current state applies ordered patches, deletes and reinserts across checkpoints', async (t) => {
  const { write, read } = await fixture(t);
  await write([record({ ...a, Note: 'first', Amount: 10 }), record({ ...b, Note: 'keep' }), state]);
  await write([record({ ...a, Amount: 20 }), record({ ...a, Note: null }), state, record({ ...b, Amount: 1 })]);
  assert.deepEqual((await read()).map(({ shop, note, amount }) => [shop, note, amount]),
    [['a', null, 20n], ['b', 'keep', 1n]]);
  const changes = [remove(a), remove(a), remove(b), record({ ...b, Note: 'reinsert' }), state];
  for (let attempt = 0; attempt < 2; attempt++) {
    assert.deepEqual(await write(changes), [state.state]);
    assert.deepEqual((await read()).map(({ shop, note, amount }) => [shop, note, amount]), [['b', 'reinsert', null]]);
  }
});

test('Iceberg truncate resets old fields and replaces rows in a single merge, including an empty result', async (t) => {
  const { write, read, open } = await fixture(t);
  await write([record({ ...a, Note: 'old' }), record(b)]);
  const before = (await open()).metadata.snapshots.length;
  await write([record({ ...a, Note: 'discard' }), truncate, record(b), truncate, record({ ...a, Amount: 3 }), state]);
  assert.equal((await open()).metadata.snapshots.length, before + 1);
  assert.deepEqual((await read()).map(({ shop, note, amount }) => [shop, note, amount]), [['a', null, 3n]]);
  assert.deepEqual(await write([truncate, state, truncate]), [state.state]);
  assert.deepEqual(await read(), []);
});

test('Iceberg replays after losing the response to a committed merge, before acknowledgement', async (t) => {
  const { write, read } = await fixture(t);
  await write([record({ ...a, Note: 'keep' }), record({ ...b, Note: 'old' })]);
  const merge = LocalTable.prototype.mergeInto;
  const fault = t.mock.method(LocalTable.prototype, 'mergeInto', async function (...args) {
    await merge.apply(this, args);
    throw new Error('connection lost after commit');
  });
  const changes = [remove(b), record({ ...a, Amount: 25 }), state];
  const attempt = new S3DataLakeDestination().write(config, catalog, changes);
  await assert.rejects(attempt.next(), (error) => error.cause?.message === 'connection lost after commit');
  fault.mock.restore();
  assert.equal((await read()).length, 1);
  assert.deepEqual(await write(changes), [state.state]);
  assert.deepEqual((await read()).map(({ shop, note, amount }) => [shop, note, amount]), [['a', 'keep', 25n]]);
});

test('Iceberg retains marker rows by default and applies CDC only to incremental append-dedup', async (t) => {
  const { write, read } = await fixture(t);
  const { cdc_mode, ...defaults } = config;
  await write([remove(a)], defaults);
  assert.ok((await read())[0]._ab_cdc_deleted_at);
  const append = { streams: [{ ...catalog.streams[0], destination_sync_mode: 'append' }] };
  await write([remove(b)], config, append);
  assert.equal((await read()).length, 2);
  await assert.rejects(write([record({ Shop: 'a', _ab_cdc_deleted_at: '2026-01-03T00:00:00Z' })]), /null primary key/);
  assert.equal((await read()).length, 2);
});
