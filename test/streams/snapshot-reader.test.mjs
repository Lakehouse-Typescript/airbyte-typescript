import assert from 'node:assert/strict';
import test from 'node:test';
import { FileBasedSource, snapshotFileReader } from '../../dist/connectors/file-based.js';

const body = Buffer.from('{"id":1}\n');
const receipt = {
  store: 'memory://private-root', path: 'logs/orders #1.jsonl', size: body.length, version: 'v1', etag: null,
};

function mock(bytes = body) {
  const calls = [];
  return {
    calls,
    openSnapshot(snapshot, options) {
      calls.push({ snapshot, signal: options.signal });
      return {
        size: snapshot.size,
        async *[Symbol.asyncIterator]() {
          yield bytes.subarray(0, 3);
          yield bytes.subarray(3);
        },
        async readRange(offset, length, signal) {
          calls.push({ offset, length, signal });
          return bytes.subarray(offset, offset + length);
        },
      };
    },
  };
}

const list = async (reader, stream = {}, signal) => Array.fromAsync(await reader.listFiles({}, stream, signal));
const read = async (reader, file, signal) => Buffer.concat(await Array.fromAsync(await reader.openFile({}, file, signal)));

test('lists glob matches lazily and pins whole and ranged reads to an immutable receipt', async () => {
  const storage = mock();
  const snapshot = { ...receipt };
  const date = new Date('2026-01-02T04:00:00+02:00');
  const reader = snapshotFileReader(storage, [
    { snapshot, modifiedAt: date },
    { snapshot: { ...receipt, path: 'other.csv' } },
  ]);
  snapshot.path = 'different.jsonl';
  snapshot.version = 'v2';
  date.setTime(0);
  const selected = await list(reader, { globs: ['logs/*', '**/*.jsonl'] });
  assert.equal(selected.length, 1);
  const [file] = selected;
  assert.equal(file.name, 'orders #1.jsonl');
  assert.equal(file.relativePath, receipt.path);
  assert.equal(file.sizeBytes, body.length);
  assert.equal(file.modifiedAt, '2026-01-02T02:00:00.000Z');
  assert.equal(file.modifiedAtReliable, true);
  assert.match(file.uri, /^opendal:\/\/[0-9a-f]{64}\/logs\/orders%20%231\.jsonl$/u);
  const other = (await list(reader, { globs: ['*.csv'] }))[0];
  assert.equal(other.modifiedAtReliable, false);
  assert.equal(other.modifiedAt, new Date(0).toISOString());
  assert.equal((await reader.readFileRange({}, file, body.length, body.length)).length, 0);
  assert.deepEqual(storage.calls, []);
  const { signal } = new AbortController();
  assert.deepEqual(await read(reader, file, signal), body);
  assert.deepEqual(await reader.readFileRange({}, file, 2, 6, signal), body.subarray(2, 6));
  assert.deepEqual(storage.calls, [{ snapshot: receipt, signal }, { snapshot: receipt, signal }, { offset: 2, length: 4, signal }]);
  assert.ok(Object.isFrozen(storage.calls[0].snapshot));
  file.version = 'mutated';
  assert.notEqual((await list(reader))[0].version, file.version);
});

test('distinguishes storage roots and revisions and rejects stale descriptors before opening storage', async () => {
  const storage = mock();
  const [first, other] = await list(snapshotFileReader(storage, [
    { snapshot: receipt }, { snapshot: { ...receipt, store: 'other' } },
  ]));
  assert.notEqual(first.uri, other.uri);
  const files = [];
  for (const etag of ['"one"', '"two"']) {
    const reader = snapshotFileReader(storage, [{ snapshot: { ...receipt, version: 'null', etag } }]);
    const [file] = await list(reader);
    files.push(file);
    assert.equal(first.uri, file.uri);
    for (const bad of [first, other, { ...file, sizeBytes: 1 }, { ...file, relativePath: 'other' }]) {
      await assert.rejects(read(reader, bad), /changed during the sync/u);
      await assert.rejects(reader.readFileRange({}, bad, 0, 0), /changed during the sync/u);
    }
    for (const [start, end] of [[-1, 1], [3, 2], [0, 0.5], [0, receipt.size + 1]]) {
      await assert.rejects(reader.readFileRange({}, file, start, end), /outside/u);
    }
  }
  assert.notEqual(files[0].version, files[1].version);
  assert.deepEqual(storage.calls, []);
});

test('checks receipt identity, glob configuration, cancellation and exact lengths', async () => {
  const storage = mock();
  const make = (changes, modifiedAt) => snapshotFileReader(storage, [{ snapshot: { ...receipt, ...changes }, modifiedAt }]);
  assert.throws(() => snapshotFileReader(storage, [
    { snapshot: receipt }, { snapshot: { ...receipt, version: 'v2' } },
  ]), /Duplicate snapshot URI/u);
  for (const patch of [
    { path: '../escape' }, { path: '/absolute' }, { size: -1 }, { size: 1.1 }, { version: null },
    { version: 'null' }, { version: null, etag: 'W/"weak"' },
  ]) assert.throws(() => make(patch), /snapshot/u);
  assert.throws(() => make({}, 'not a date'), /modifiedAt/u);
  const reader = make({});
  for (const config of [{ urls: [] }, { globs: [] }, { globs: [''] }, { globs: ['../*'] }, { globs: [3] }]) {
    await assert.rejects(list(reader, config), /glob/u);
  }
  const [file] = await list(reader);
  const reason = new Error('stop');
  const signal = AbortSignal.abort(reason);
  await assert.rejects(list(reader, {}, signal), e => e === reason);
  await assert.rejects(read(reader, file, signal), e => e === reason);
  await assert.rejects(reader.readFileRange({}, file, 0, 1, signal), e => e === reason);
  assert.deepEqual(storage.calls, []);
  const short = snapshotFileReader(mock(body.subarray(0, 3)), [{ snapshot: receipt }]);
  await assert.rejects(read(short, file), /Incomplete/u);
  await assert.rejects(short.readFileRange({}, file, 0, body.length), /range size/u);
  const wrong = snapshotFileReader(mock(Buffer.concat([body, body])), [{ snapshot: receipt }]);
  await assert.rejects(read(wrong, file), /Invalid snapshot bytes/u);
});

test('incremental Airbyte sync skips the same receipt and reads a same-size revision with no supplied date', async () => {
  const config = {
    start_date: '2025-01-01T00:00:00Z',
    streams: [{ name: 'orders', format: 'jsonl', globs: ['**/*.jsonl'], user_schema: { id: 'integer' } }],
  };
  const catalog = { streams: [{ stream: { name: 'orders' }, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
  async function sync(id, state) {
    const storage = mock(Buffer.from(`{"id":${id}}\n`));
    const reader = snapshotFileReader(storage, [{ snapshot: { ...receipt, version: 'v' + id } }]);
    const source = new FileBasedSource({ reader });
    const messages = await Array.fromAsync(source.read(config, catalog, state ? [state] : []));
    const records = messages.filter(m => m.type === 'RECORD').map(m => m.record.data.id);
    return { records, state: messages.findLast(m => m.type === 'STATE')?.state, opens: storage.calls.length };
  }
  const first = await sync(1);
  assert.deepEqual(first.records, [1]);
  assert.ok(first.state);
  const again = await sync(1, first.state);
  assert.deepEqual(again.records, []);
  assert.equal(again.opens, 0);
  assert.deepEqual((await sync(2, first.state)).records, [2]);
});
