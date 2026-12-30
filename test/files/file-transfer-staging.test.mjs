import assert from 'node:assert/strict';
import { mkdtemp, readFile, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { FileBasedSource } from '../../dist/connectors/file-based.js';

const config = {
  checkpoint_interval_files: 1,
  delivery_method: { delivery_type: 'use_file_transfer', preserve_directory_structure: true },
  streams: [{ name: 'records', format: 'jsonl', globs: ['*'] }],
};

function entry(relativePath, content, version = '1') {
  return {
    uri: `memory://${relativePath}`, name: relativePath.split('/').at(-1), relativePath,
    modifiedAt: '2025-01-01T00:00:00.000Z', sizeBytes: Buffer.byteLength(content), version, content,
  };
}

function fixture(files) {
  const opened = [];
  const reader = {
    async *listFiles() { yield* files; },
    async *openFile(_configuration, file) {
      opened.push(file.relativePath);
      yield Buffer.from(file.content);
    },
  };
  return { source: new FileBasedSource({ reader }), opened };
}

async function read(source, configuration, { includeFiles = true, state, directory, signal } = {}) {
  const catalog = { streams: [{ stream: { name: 'records' }, sync_mode: 'incremental',
    destination_sync_mode: 'append', include_files: includeFiles }] };
  const transfer = directory === undefined ? undefined : { directory, stagingDirectory: directory };
  const messages = [];
  for await (const message of source.read(configuration, catalog, state, signal, undefined, transfer)) {
    messages.push(message);
  }
  return {
    records: messages.filter((message) => message.type === 'RECORD').map((message) => message.record),
    states: messages.filter((message) => message.type === 'STATE').map((message) => message.state),
  };
}

test('file transfers stage original bytes and resume from completed files', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'file-transfer-'));
  const files = [entry('nested/data.JSONL', '{"id":1}\n'), entry('other/data.csv', 'id\n2\n')];
  const { source, opened } = fixture(files);
  try {
    await assert.rejects(read(source, config), /staging directory/u);
    const result = await read(source, config, { directory });
    assert.equal(result.states.length, 2);
    assert.deepEqual(result.records.map((record) => record.data.mime_type), ['application/x-ndjson', 'text/csv']);
    for (const record of result.records) {
      const file = files.find((item) => item.uri === record.data.source_uri);
      assert.equal(record.data.folder, file.relativePath.split('/')[0]);
      assert.equal(record.data.bytes, file.sizeBytes);
      assert.equal(record.file_reference.source_file_relative_path, `records/${file.relativePath}`);
      assert.equal(record.file_reference.file_size_bytes, file.sizeBytes);
      assert.equal(await readFile(record.file_reference.staging_file_url, 'utf8'), file.content);
    }
    const resumed = await read(source, config, { directory, state: [result.states.at(-1)] });
    assert.deepEqual(resumed.records, []);
    assert.deepEqual(opened, ['nested/data.JSONL', 'other/data.csv']);
    files[0] = entry('nested/data.JSONL', '{"id":3}\n', '2');
    await rm(join(directory, 'records', 'nested', 'data.JSONL'));
    const changed = await read(source, config, { directory, state: [result.states.at(-1)] });
    assert.equal(changed.records.length, 1);
    assert.equal(await readFile(changed.records[0].file_reference.staging_file_url, 'utf8'), files[0].content);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('file metadata can be emitted without downloading or staging content', async () => {
  const { source, opened } = fixture([
    entry('a.avro', 'a'), entry('b.ndjson', 'b'), entry('c.parquet', 'c'), entry('d.gz', 'd'),
    entry('e.zip', 'e'), entry('f.unknown', 'f'),
  ]);
  const result = await read(source, config, { includeFiles: false });
  assert.deepEqual(result.records.map((record) => record.data.mime_type), [
    'application/avro', 'application/x-ndjson', 'application/vnd.apache.parquet',
    'application/gzip', 'application/zip', 'application/octet-stream',
  ]);
  assert.ok(result.records.every((record) => record.file_reference === undefined && record.data.folder === ''));
  assert.deepEqual(opened, []);
  assert.deepEqual((await read(source, config, { includeFiles: false, state: [result.states.at(-1)] })).records, []);
});

test('flattened paths detect collisions before opening any files', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'file-transfer-collision-'));
  const { source, opened } = fixture([entry('one/data.json', 'one'), entry('two/data.json', 'two')]);
  const flattened = { ...config, delivery_method: { delivery_type: 'use_file_transfer', preserve_directory_structure: false } };
  try {
    await assert.rejects(read(source, flattened, { directory }), /same raw-file path/u);
    assert.deepEqual(opened, []);
    assert.deepEqual(await readdir(directory), []);
    const metadata = await read(source, flattened, { includeFiles: false });
    assert.equal(metadata.records.length, 2);
    assert.ok(metadata.records.every((record) => record.data.folder === ''));
    await assert.rejects(read(source, { ...config, delivery_method: {
      delivery_type: 'use_file_transfer', preserve_directory_structure: 'false',
    } }, { directory }), /must be a boolean/u);
    const controller = new AbortController();
    controller.abort(new Error('cancelled'));
    await assert.rejects(read(source, config, { directory, signal: controller.signal }), /cancelled/u);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
