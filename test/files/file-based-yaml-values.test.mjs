import assert from 'node:assert/strict';
import test from 'node:test';
import { FileBasedSource } from '../../dist/connectors/file-based.js';

async function readYaml(text, options = {}) {
  const bytes = Buffer.from(text);
  const file = { uri: 'memory://items.yaml', name: 'items.yaml', relativePath: 'items.yaml',
    modifiedAt: '2025-01-01T00:00:00.000Z', sizeBytes: bytes.length, version: '1' };
  const source = new FileBasedSource({ reader: {
    async *listFiles() { yield file; },
    async *openFile() { yield bytes; },
  } });
  const rows = [];
  for await (const message of source.read({ streams: [{ name: 'items', format: 'yaml', globs: ['*'], reader_options: options }] }, {
    streams: [{ stream: { name: 'items' }, sync_mode: 'full_refresh', destination_sync_mode: 'append' }],
  })) {
    if (message.type === 'RECORD') {
      const { _ab_source_file_url, _ab_source_file_last_modified, ...row } = message.record.data;
      rows.push(row);
    }
  }
  return rows;
}

test('YAML converts tagged values and preserves large integers across documents', async () => {
  const text = [
    '---', 'null', '---',
    'id: 9007199254740993', 'small: 42', 'blob: !!binary SGVsbG8=',
    'date: !!timestamp 2025-01-01T00:00:00Z', 'tags: !!set {a: null, b: null}',
    'ordered: !!omap [a: 1, b: 2]', 'infinite: .inf', 'invalid_number: .nan',
    '---', 'id: 7', '',
  ].join('\n');
  assert.deepEqual(await readYaml(text), [
    { id: '9007199254740993', small: 42, blob: 'SGVsbG8=', date: '2025-01-01T00:00:00.000Z',
      tags: ['a', 'b'], ordered: { a: 1, b: 2 }, infinite: null, invalid_number: null },
    { id: 7 },
  ]);
});

test('YAML rejects cyclic and excessively nested values', async () => {
  for (const text of ['value: &loop {self: *loop}', 'value: &loop [*loop]']) {
    await assert.rejects(readYaml(text), /cyclic alias/u);
  }
  await assert.rejects(readYaml('value: ' + '['.repeat(66) + '1' + ']'.repeat(66)), /nested too deeply/u);
  await assert.rejects(readYaml('items: {id: 1}', { items_path: 'items' }), /resolve to an array/u);
  await assert.rejects(readYaml('---\n42\n'), /must be an object/u);
});
