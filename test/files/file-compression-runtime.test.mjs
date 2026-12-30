import assert from 'node:assert/strict';
import test from 'node:test';
import { gzipSync } from 'node:zlib';
import { strToU8, zipSync } from 'fflate';
import { FileBasedSource } from '../../dist/connectors/file-based.js';

function fixture(format, filename, bytes, readerOptions = {}) {
  const data = Buffer.from(bytes);
  const file = { uri: `memory://${filename}`, name: filename, relativePath: filename,
    modifiedAt: '2025-01-01T00:00:00.000Z', sizeBytes: data.length, version: '1' };
  const reader = { async *listFiles() { yield file; }, async *openFile() {
    for (let i = 0; i < data.length; i += 7) yield data.subarray(i, i + 7);
  } };
  return { source: new FileBasedSource({ reader }), config: { streams: [{ name: 'items', format,
    globs: ['*'], reader_options: readerOptions }] } };
}
async function read({ source, config }) {
  const rows = [];
  for await (const m of source.read(config, { streams: [{ stream: { name: 'items' }, sync_mode: 'full_refresh',
    destination_sync_mode: 'append' }] })) {
    if (m.type === 'RECORD') {
      const { _ab_source_file_url, _ab_source_file_last_modified, ...data } = m.record.data;
      assert.ok(_ab_source_file_url && _ab_source_file_last_modified);
      rows.push(data);
    }
  }
  return rows;
}

test('reads a selected ZIP member and enforces its expanded size', async () => {
  const archive = zipSync({ 'folder/': new Uint8Array(), 'first.jsonl': strToU8('{"id":1}\n'),
    'folder/second.jsonl': strToU8('{"id":2}\n{"id":3}\n') });
  const selected = fixture('jsonl', 'data.zip', archive, { compression: 'zip', zip_member: 'folder/second.jsonl' });
  assert.deepEqual(await read(selected), [{ id: 2 }, { id: 3 }]);
  assert.deepEqual(await read(fixture('jsonl', 'data.ZIP', archive)), [{ id: 1 }]);
  await assert.rejects(read(fixture('jsonl', 'data.zip', archive, { compression: 'zip', zip_member: 'missing' })), /configured member/u);
  await assert.rejects(read(fixture('jsonl', 'data.zip', archive, { compression: 'zip', max_uncompressed_size_bytes: 3 })), /exceeds/u);
  await assert.rejects(read(fixture('jsonl', 'data.zip', zipSync({ 'folder/': new Uint8Array() }))), /regular file/u);
  await assert.rejects(read(fixture('jsonl', 'data.zip', 'broken')), /Could not read ZIP/u);
});

test('infers fixed-width columns and respects explicit ranges and names', async () => {
  const text = 'id   name\n1    User01 \n2    User17 \n';
  assert.deepEqual(await read(fixture('fwf', 'data.fwf', text)), [{ id: 1, name: 'User01' }, { id: 2, name: 'User17' }]);
  const explicit = fixture('fwf', 'data.fwf', 'skip\n01   1.5\n02   -2.0\n', {
    skip_rows: 1, colspecs: [[0, 2], [5, 9]], names: ['id', 'value'], header: null,
  });
  assert.deepEqual(await read(explicit), [{ id: 1, value: 1.5 }, { id: 2, value: -2 }]);
  await assert.rejects(read(fixture('fwf', 'data.fwf', 'abc', { colspecs: [[0, 2], [1, 3]] })), /non-overlapping/u);
  await assert.rejects(read(fixture('fwf', 'data.fwf', 'abcdef', { widths: [2], names: ['id'] })), /beyond/u);
});

test('preserves fixed-width numeric boundaries and reports missing headers', async () => {
  const row = (id, value) => id.padEnd(18) + value.padEnd(8);
  const text = [row('9007199254740993', '.5'), row('-9007199254740993', '1e999'),
    row('+12', ''), '', row('7', '-2.5')].join('\n');
  const options = { widths: [18, 8], names: ['id', 'value'], header: null };
  assert.deepEqual(await read(fixture('fwf', 'data.fwf', text, options)), [
    { id: '9007199254740993', value: 0.5 }, { id: '-9007199254740993', value: '1e999' },
    { id: 12, value: null }, { id: 7, value: -2.5 },
  ]);
  assert.deepEqual(await read(fixture('fwf', 'data.fwf', 'one\n', { ...options, skip_rows: 3 })), []);
  await assert.rejects(read(fixture('fwf', 'data.fwf', 'id name\n', {
    colspecs: [[0, 2], [3, 7]], header: 2,
  })), /does not contain header row 2/u);
  await assert.rejects(read(fixture('fwf', 'data.fwf', 'id id\n', {
    colspecs: [[0, 2], [3, 5]], header: 0,
  })), /non-empty, unique column names/u);
  await assert.rejects(read(fixture('fwf', 'data.fwf', '  \n\n')), /no detectable columns/u);
});

test('preserves YAML integers and reads multiple documents with aliases', async () => {
  const text = 'id: 9007199254740993\nmeta: &meta\n  count: 2\ncopy: *meta\n---\nid: 3\nmeta: {count: 4}\n';
  assert.deepEqual(await read(fixture('yaml', 'data.yaml', text)), [
    { id: '9007199254740993', meta: { count: 2 }, copy: { count: 2 } }, { id: 3, meta: { count: 4 } },
  ]);
  await assert.rejects(read(fixture('yaml', 'data.yaml', 'root: &root {self: *root}\n')), /cyclic alias/u);
  await assert.rejects(read(fixture('yaml', 'data.yaml', 'id: 1\nid: 2\n')), /Invalid YAML/u);
});

test('gzip reads close the source when decompression fails or is cancelled', async () => {
  await assert.rejects(read(fixture('jsonl', 'data.gz', 'invalid gzip')), /Could not decompress gzip/u);
  const controller = new AbortController();
  const reason = new Error('Read cancelled');
  const bytes = gzipSync(Buffer.from('{"id":1}\n'));
  let closed = false;
  const file = { uri: 'memory://data.gz', name: 'data.gz', relativePath: 'data.gz',
    modifiedAt: '2025-01-01T00:00:00.000Z', sizeBytes: bytes.length };
  const source = new FileBasedSource({ reader: {
    async *listFiles() { yield file; },
    async *openFile(_config, _file, signal) {
      try {
        yield bytes.subarray(0, 10);
        controller.abort(reason);
        signal.throwIfAborted();
      } finally { closed = true; }
    },
  } });
  const config = { streams: [{ name: 'items', format: 'jsonl', globs: ['*'] }] };
  await assert.rejects(async () => {
    for await (const _message of source.read(config, { streams: [{ stream: { name: 'items' },
      sync_mode: 'full_refresh', destination_sync_mode: 'append' }] }, undefined, controller.signal)) {}
  }, (error) => error === reason);
  assert.equal(closed, true);
});
