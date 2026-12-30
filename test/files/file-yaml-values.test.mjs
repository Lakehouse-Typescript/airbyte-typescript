import assert from 'node:assert/strict';
import test from 'node:test';
import { FileBasedSource } from '../../dist/connectors/file-based.js';

function fixture(text) {
  const bytes = Buffer.from(text);
  const file = { uri: 'memory://items.yaml', name: 'items.yaml', relativePath: 'items.yaml',
    modifiedAt: '2025-01-01T00:00:00.000Z', sizeBytes: bytes.length, version: '1' };
  const source = new FileBasedSource({ reader: {
    async *listFiles() { yield file; },
    async *openFile() {
      for (let index = 0; index < bytes.length; index += 3) yield bytes.subarray(index, index + 3);
    },
  } });
  return { source, config: { streams: [{ name: 'items', format: 'yaml', globs: ['*'] }] } };
}

async function read(text) {
  const { source, config } = fixture(text);
  const rows = [];
  for await (const message of source.read(config, { streams: [{ stream: { name: 'items' },
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
    if (message.type !== 'RECORD') continue;
    const { _ab_source_file_url, _ab_source_file_last_modified, ...data } = message.record.data;
    rows.push(data);
  }
  return rows;
}

test('preserves YAML tagged values, aliases and document boundaries', async () => {
  const text = [
    '---', 'label: café', 'binary: !!binary AP8=', 'set: !!set {alpha: null, beta: null}',
    'map: !!omap [{1: first}, {second: 2}]', 'date: !!timestamp 2025-01-01T00:00:00Z',
    'large: 9007199254740993', 'infinity: .inf', 'shared: &shared {nested: value}',
    'copy: *shared', '__proto__: safe', '---', 'null', '---', 'id: 2',
  ].join('\n');
  const rows = await read(text);
  assert.deepEqual(rows, [
    { label: 'café', binary: 'AP8=', set: ['alpha', 'beta'], map: { '1': 'first', second: 2 },
      date: '2025-01-01T00:00:00.000Z', large: '9007199254740993', infinity: null,
      shared: { nested: 'value' }, copy: { nested: 'value' }, ['__proto__']: 'safe' },
    { id: 2 },
  ]);
  assert.equal(Object.getPrototypeOf(rows[0]), Object.prototype);
});

test('rejects invalid YAML documents and cyclic aliases', async () => {
  for (const [text, error] of [
    ['id: 1\nid: 2\n', /Invalid YAML/u],
    ['---\n- id: 1\n- scalar\n', /must be an object/u],
    ['root: &root {again: *root}\n', /cyclic alias/u],
    ['---\n- id: 1\n---\n[broken\n', /Invalid YAML.*document 2/u],
  ]) await assert.rejects(read(text), error);
});
