import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

function source(transformations, rows) {
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' }, transformations,
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } } }],
  }, { client: new HttpClient({ maxRetries: 0, fetcher: async () => Response.json({ rows }) }) });
}

async function read(reader) {
  const catalog = await reader.discover({});
  const records = [];
  for await (const message of await reader.read({}, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') records.push(message.record.data);
  }
  return records;
}

test('flattens wildcard paths while preserving unrelated and missing fields', async () => {
  const transformation = { type: 'DpathFlattenFields', field_path: ['groups', '*', 'attrs'], delete_origin_value: true,
    key_transformation: { type: 'KeyTransformation', prefix: '{{ config.prefix }}', suffix: '_value' } };
  const reader = source([transformation], [
    { id: 1, groups: [{ attrs: { name: 'first' } }, null, {}, { attrs: null }] },
    { id: 2, groups: { a: { attrs: { name: 'second' } }, b: { other: 1 } } },
    { id: 3, groups: [{ attrs: 'text' }] },
    { id: 4, groups: [] },
  ]);
  const catalog = await reader.discover({ prefix: 'attr_' });
  const records = [];
  for await (const message of await reader.read({ prefix: 'attr_' }, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') records.push(message.record.data);
  }
  assert.deepEqual(records, [
    { id: 1, groups: [{}, null, {}, {}], attr_name_value: 'first' },
    { id: 2, groups: { a: {}, b: { other: 1 } }, attr_name_value: 'second' },
    { id: 3, groups: [{ attrs: 'text' }] },
    { id: 4, groups: [] },
  ]);
});

test('handles nested array indexes, replacement and key collisions', async () => {
  const rows = [{ id: 1, groups: [[{ attrs: { title: 'a' } }], []] },
    { id: 2, groups: [[{ attrs: { title: 'b' } }]], title: 'existing' }];
  assert.deepEqual(await read(source([{ type: 'DpathFlattenFields', field_path: ['groups', '*', '0', 'attrs'],
    delete_origin_value: true }], rows)), [
    { id: 1, groups: [[{}], []], title: 'a' }, rows[1],
  ]);
  assert.deepEqual(await read(source([{ type: 'DpathFlattenFields', field_path: ['attributes'], replace_record: true }], [
    { id: 1, attributes: { title: 'a' } }, { id: 2, attributes: {} },
  ])), [{ title: 'a' }, { id: 2, attributes: {} }]);
});

test('validates flatten options', async () => {
  for (const [options, error] of [
    [{ field_path: 'attrs' }, /field_path must be an array/u],
    [{ delete_origin_value: 'yes' }, /delete_origin_value must be a boolean/u],
    [{ replace_record: 1 }, /replace_record must be a boolean/u],
    [{ key_transformation: { type: 'KeyTransformation', prefix: 3 } }, /prefix and suffix must resolve to strings/u],
  ]) {
    const reader = source([{ type: 'DpathFlattenFields', field_path: ['attrs'], ...options }], []);
    await assert.rejects(() => read(reader), error);
  }
});
