import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

function source(rows, transformations) {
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

const add = (path, value, value_type) => ({ type: 'AddedFieldDefinition', path, value,
  ...(value_type === undefined ? {} : { value_type }) });

test('field transformations write and remove nested array entries', async () => {
  const original = { id: 1, existing: [{ name: 'old' }, 'replace'], remove: ['a', 'b'] };
  const transformations = [
    { type: 'AddFields', fields: [
      add(['existing', '0', 'name'], 'new'),
      add(['existing', '1', 'value'], '42', 'integer'),
      add(['created', '2', 'active'], 'true', 'boolean'),
      add(['empty'], '{{ record.missing }}', 'string'),
    ] },
    { type: 'RemoveFields', field_pointers: [['remove', '0'], ['missing', 'x'], ['existing', '8']] },
  ];
  assert.deepEqual(await read(source([original], transformations)), [{
    id: 1, existing: [{ name: 'new' }, { value: 42 }], remove: [null, 'b'],
    created: [null, null, { active: true }], empty: 'None',
  }]);
  assert.deepEqual(original.existing, [{ name: 'old' }, 'replace']);
});

test('field transformations reject invalid array paths and scalar conversions', async () => {
  for (const [field, expected] of [
    [add(['items', 'label'], '1'), /non-negative index/u],
    [add(['items', '100001'], '1'), /must not exceed 100000/u],
    [add(['value'], '{{ record }}', 'string'), /scalar string/u],
    [add(['value'], 'maybe', 'boolean'), /true or false/u],
    [add(['value'], 'not a number', 'number'), /finite number/u],
    [add(['value'], '1.5', 'integer'), /safe integer/u],
  ]) {
    await assert.rejects(read(source([{ items: [] }], [{ type: 'AddFields', fields: [field] }])), expected);
  }
});
