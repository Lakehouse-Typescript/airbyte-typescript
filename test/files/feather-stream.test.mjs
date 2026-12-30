import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { gzipSync } from 'node:zlib';
import * as arrow from 'arrow-typescript';
import { FileBasedSource, LocalFileStreamReader } from '../../dist/connectors/file-based.js';

const { schema, field, decimal, fixedSizeList, mapType, struct, timestamp, vectorFromArray,
  recordBatchFromArrays, tableToIPC, writeIPCStream } = arrow;
const catalog = { streams: [{ stream: { name: 'orders' }, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
const file = { name: 'orders.arrows', uri: 'memory://orders.arrows', relativePath: 'orders.arrows',
  modifiedAt: '2026-01-15T00:00:00.000Z', version: '1' };
const fields = schema([
  field('id', 'int64', false), field('amount', decimal(20, 4)), field('created', timestamp('us', 'UTC')),
  field('vec', fixedSizeList('float32', 2, false)), field('note', 'utf8'),
]);
const data = recordBatchFromArrays({
  id: [9007199254740993n, 2n, 3n], amount: [12345678901234567890n, -1n, null],
  created: [1767225600123456n, -1n, null], vec: [[1, 0], [0, 1], null], note: ['A', 'B', 'A'],
}, fields);
const parts = [data.slice(0, 1), data.slice(1)];
const options = { columns: ['amount', 'id', 'created', 'vec'], timestamps: 'iso8601' };
const expected = [
  { amount: '1234567890123456.7890', id: '9007199254740993', created: '2026-01-01T00:00:00.123456Z', vec: [1, 0] },
  { amount: '-0.0001', id: 2, created: '1969-12-31T23:59:59.999999Z', vec: [0, 1] },
  { amount: null, id: 3, created: null, vec: null },
];

function fixture(openFile, readerOptions = options, metadata = {}, readFileRange) {
  const source = new FileBasedSource({ reader: {
    async *listFiles() { yield { ...file, ...metadata }; }, openFile, readFileRange,
  } });
  const config = { streams: [{ name: 'orders', format: 'feather', reader_options: readerOptions }], checkpoint_interval_files: 1 };
  return {
    discover: async () => (await source.discover(config)).streams[0].json_schema.properties,
    read: (state, signal) => source.read(config, catalog, state, signal),
  };
}

function chunks(bytes, length = 13) {
  return async function* () {
    for (let i = 0; i < bytes.length; i += length) yield bytes.subarray(i, i + length);
  };
}

function row(message) {
  const { _ab_source_file_url, _ab_source_file_last_modified, ...record } = message.record.data;
  return record;
}

test('projected IPC file and stream records agree across fragmented input, compression and replay', async () => {
  const table = new arrow.Table(fields, parts);
  for (const format of ['file', 'stream']) {
    const bytes = tableToIPC(table, format, { compression: 'lz4', dictionaryColumns: ['note'] });
    for (const zipped of [false, true]) {
      const content = zipped ? gzipSync(bytes) : bytes;
      const f = fixture(chunks(content, 3), options, {
        name: zipped ? 'orders.arrow.gz' : 'orders.arrow', sizeBytes: content.length,
      });
      const properties = await f.discover();
      assert.deepEqual(properties.id.type, ['integer', 'string']);
      assert.deepEqual(properties.amount, { type: ['string', 'null'] });
      assert.deepEqual(properties.created, { type: ['string', 'null'], format: 'date-time' });
      assert.deepEqual(properties.vec, { type: ['array', 'null'], minItems: 2, maxItems: 2, items: { type: ['number', 'null'] } });
      assert.equal(properties.note, undefined);
      const messages = await Array.fromAsync(f.read());
      assert.deepEqual(messages.map((m) => m.type), ['RECORD', 'RECORD', 'RECORD', 'STATE']);
      assert.deepEqual(messages.slice(0, 3).map(row), expected);
      assert.deepEqual(Object.keys(row(messages[0])), options.columns);
      const replay = await Array.fromAsync(f.read([messages.at(-1).state]));
      assert.equal(replay.some((m) => m.type === 'RECORD'), false);
    }
  }
});

test('a schema-only IPC stream discovers its projected fields and checkpoints zero records', async () => {
  const f = fixture(() => writeIPCStream(fields, []));
  const properties = await f.discover();
  assert.deepEqual(properties.amount.type, ['string', 'null']);
  assert.deepEqual(properties.id.type, ['integer', 'string']);
  assert.deepEqual((await Array.fromAsync(f.read())).map((m) => m.type), ['STATE']);
});

test('default Feather globs pick up the names sent by ClickHouse HTTP', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'airbyte-ipc-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  await writeFile(join(dir, 'result.Arrow'), tableToIPC(parts[0], 'file'));
  await writeFile(join(dir, 'result.ArrowStream'), tableToIPC(parts[1], 'stream'));
  const source = new FileBasedSource({ reader: new LocalFileStreamReader(dir) });
  const config = { streams: [{ name: 'orders', format: 'feather', reader_options: options }] };
  const messages = await Array.fromAsync(source.read(config, catalog));
  const records = messages.filter((m) => m.type === 'RECORD').map(row);
  assert.deepEqual(records.sort((a, b) => Number(BigInt(b.id) - BigInt(a.id))), [expected[0], expected[2], expected[1]]);
});

test('exact UTC fractions, negative scales and nested decimals use their declared types', async () => {
  const meta = struct([field('at', timestamp('ns')), field('small', decimal(3, 8))]);
  const table = arrow.tableFromArrays({
    cents: vectorFromArray([-299n, 0n], decimal(8, -2)),
    info: vectorFromArray([{ at: -1n, small: -12n }, { at: 1n, small: 0n }], meta),
    time: vectorFromArray([-1n, 2n], timestamp('s')),
    totals: vectorFromArray([[['__proto__', 100n]], []], mapType('utf8', decimal(8, 2))),
  });
  const f = fixture(chunks(tableToIPC(table, 'stream'), 1), { timestamps: 'iso8601' });
  const properties = await f.discover();
  assert.deepEqual(properties.info.properties.small.type, ['string', 'null']);
  assert.equal(properties.info.properties.at.format, 'date-time');
  assert.deepEqual(properties.totals.additionalProperties.type, ['string', 'null']);
  assert.deepEqual((await Array.fromAsync(f.read())).slice(0, 2).map(row), [
    { cents: '-29900', info: { at: '1969-12-31T23:59:59.999999999Z', small: '-0.00000012' },
      time: '1969-12-31T23:59:59Z', totals: { ['__proto__']: '1.00' } },
    { cents: '0', info: { at: '1970-01-01T00:00:00.000000001Z', small: '0.00000000' },
      time: '1970-01-01T00:00:02Z', totals: {} },
  ]);
});

test('truncated files, missing markers, trailing data and late transport errors never complete the file', async () => {
  const stream = tableToIPC(data, 'stream');
  const ipcFile = tableToIPC(data, 'file');
  for (const openFile of [
    chunks(stream.subarray(0, -9)), chunks(stream.subarray(0, -8)), chunks(stream.subarray(0, -1)),
    chunks(ipcFile.subarray(0, -2)), chunks(Buffer.concat([stream, stream]), stream.length * 2),
    async function* () { yield stream; throw new Error('late provider error'); },
    async function* () { yield stream; yield new Uint8Array([1]); },
  ]) {
    const seen = [];
    await assert.rejects(async () => {
      for await (const message of fixture(openFile).read()) seen.push(message.type);
    }, /Feather/);
    assert.equal(seen.includes('STATE'), false);
  }
  await assert.rejects(Array.fromAsync(fixture(chunks(stream), options, { sizeBytes: stream.length + 1 }).read()), /Feather/);
});

test('an Int64 with the same bytes as the end marker remains data', async () => {
  const bytes = tableToIPC(arrow.tableFromArrays({ id: vectorFromArray([4294967295n], 'int64') }), 'stream');
  const input = (data) => Array.fromAsync(fixture(chunks(data), {}).read());
  assert.deepEqual(row((await input(bytes))[0]), { id: 4294967295 });
  await assert.rejects(input(bytes.subarray(0, -8)), /Feather/);
  await assert.rejects(input(Buffer.concat([bytes, bytes.subarray(-8)])), /Feather/);
  await assert.rejects(fixture(chunks(bytes), { columns: ['missing'] }).discover(), /column missing/);
});

test('cancellation interrupts a pending prefix read', { timeout: 2000 }, async () => {
  const controller = new AbortController();
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  const f = fixture(async function* () {
    started.resolve();
    await release.promise;
    yield tableToIPC(data, 'stream');
  });
  const pending = f.read(undefined, controller.signal).next();
  try {
    await started.promise;
    controller.abort(new Error('interrupt stalled prefix'));
    await assert.rejects(pending, /interrupt stalled prefix/);
  } finally {
    release.resolve();
  }
});

test('cancellation after the first row stops the scan before its checkpoint', async () => {
  const controller = new AbortController();
  const it = fixture(() => writeIPCStream(fields, parts)).read(undefined, controller.signal);
  assert.deepEqual(row((await it.next()).value), expected[0]);
  controller.abort(new Error('stop reading'));
  await assert.rejects(it.next(), /stop reading/);
  assert.equal((await it.next()).done, true);
  await assert.rejects(fixture(chunks([]), { timestamps: 'localtime' }).discover(), /timestamps/);
});

if (arrow.openIPCStream) {
  test('discovery reads just the schema, and early exit closes the stream after one batch', async () => {
    let pulled = 0;
    let closed = 0;
    const f = fixture(async function* () {
      try {
        yield* writeIPCStream(fields, (async function* () {
          pulled++; yield parts[0];
          throw new Error('downstream already has the requested row');
        })());
      } finally { closed++; }
    });
    await f.discover();
    assert.deepEqual([pulled, closed], [0, 1]);
    const it = f.read();
    assert.deepEqual(row((await it.next()).value), expected[0]);
    await it.return();
    assert.deepEqual([pulled, closed], [1, 2]);
  });
}

if (arrow.openIPCFileAsync) {
  test('range-projected Arrow files skip large unused payloads during discovery and reads', async () => {
    const bytes = tableToIPC(arrow.tableFromArrays({ id: [7], payload: [new Uint8Array(1024 * 1024)] }), 'file');
    let requested = 0;
    const f = fixture(async function* () { assert.fail('unexpected full-object request'); }, { columns: ['id'] },
      { sizeBytes: bytes.length }, async (_config, _file, start, end) => {
        requested += end - start;
        return bytes.subarray(start, end);
      });
    assert.deepEqual((await f.discover()).id.type, ['number', 'null']);
    const messages = await Array.fromAsync(f.read());
    assert.equal(row(messages[0]).id, 7);
    assert.equal(messages[1].type, 'STATE');
    assert.ok(requested < 16384, `read ${requested} of ${bytes.length} bytes`);
  });
}
