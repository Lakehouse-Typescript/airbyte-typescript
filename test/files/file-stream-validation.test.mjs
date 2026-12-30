import assert from 'node:assert/strict';
import test from 'node:test';
import { createFileBasedSpecification, FileBasedSource } from '../../dist/connectors/file-based.js';

const stream = { name: 'items', format: 'jsonl', globs: ['*.jsonl'] };

function reader(supportsUrls = true, hasFiles = false) {
  let listed = 0;
  return {
    supportsUrls,
    get listed() { return listed; },
    async *listFiles() {
      listed++;
      if (hasFiles) yield { uri: 'memory://items', name: 'items', relativePath: 'items',
        modifiedAt: '2025-01-01T00:00:00Z' };
    },
    async *openFile() {
      if (!hasFiles) assert.fail('No files should be opened');
      yield Buffer.from('{"id":1}\n');
    },
  };
}

test('file streams validate their selectors and schema before listing files', async () => {
  const files = reader(false);
  const source = new FileBasedSource({ reader: files });
  const cases = [
    [{}, /streams must be a non-empty array/u],
    [{ streams: [] }, /streams must be a non-empty array/u],
    [{ streams: [null] }, /streams\[0\]/u],
    [{ streams: [{ ...stream, name: '' }] }, /name must be/u],
    [{ streams: [{ ...stream, format: 'unknown' }] }, /No file parser/u],
    [{ streams: [{ ...stream, namespace: 12 }] }, /namespace must be a string/u],
    [{ streams: [{ ...stream, urls: ['https://example.com/items'] }] }, /cannot combine URLs and globs/u],
    [{ streams: [{ name: 'items', format: 'jsonl', urls: ['https://example.com/items'] }] }, /urls is not supported/u],
    [{ streams: [{ ...stream, globs: [] }] }, /at least one non-empty pattern/u],
    [{ streams: [{ ...stream, globs: ['  '] }] }, /at least one non-empty pattern/u],
    [{ streams: [{ ...stream, user_schema: { id: 'unsupported' } }] }, /unsupported JSON type/u],
    [{ streams: [{ ...stream, user_schema: { id: 12 } }] }, /JSON type name or schema object/u],
    [{ streams: [stream, stream] }, /names and namespaces must be unique/u],
  ];
  for (const [config, message] of cases) await assert.rejects(source.discover(config), message);
  assert.equal(files.listed, 0);
  assert.deepEqual(await source.check({ streams: [stream] }), { status: 'FAILED', message: 'No files matched stream items' });
});

test('URL selectors and stream namespaces are validated independently', async () => {
  const files = reader(true, true);
  const source = new FileBasedSource({ reader: files });
  for (const urls of [[], ['  ']]) {
    await assert.rejects(source.discover({ streams: [{ name: 'items', format: 'jsonl', urls }] }),
      /at least one non-empty URL/u);
  }
  const catalog = await source.discover({ streams: [
    { ...stream, namespace: 'one', user_schema: { id: 'integer' } },
    { ...stream, namespace: 'two', user_schema: { id: { type: 'string' } } },
  ] });
  assert.deepEqual(catalog.streams.map((entry) => [entry.namespace, entry.json_schema.properties.id.type]),
    [['one', 'integer'], ['two', 'string']]);
});

test('file parser and specification formats must be unique and named', () => {
  for (const formats of [[], ['jsonl', 'jsonl'], ['']]) {
    assert.throws(() => createFileBasedSpecification({}, [], formats), /non-empty list of unique names/u);
  }
  assert.throws(() => new FileBasedSource({ parsers: [{ format: 'jsonl' }] }), /parser formats must be unique/u);
});
