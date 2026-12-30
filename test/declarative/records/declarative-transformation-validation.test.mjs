import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

function source(transformations, classes = new Map()) {
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' }, transformations,
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } } }],
  }, { customTransformationClasses: classes, client: new HttpClient({ maxRetries: 0,
    fetcher: async () => Response.json({ rows: [{ id: 1, value: 'User01' }] }) }) });
}

const field = (extra) => ({ type: 'AddedFieldDefinition', path: ['label'], value: 'label', ...extra });

test('rejects malformed record transformations during discovery', async () => {
  const cases = [
    ['invalid', /transformations must be an array/u],
    [[{ type: 'AddFields', condition: 1, fields: [] }], /condition must be/u],
    [[{ type: 'AddFields' }], /fields must be an array/u],
    [[{ type: 'AddFields', fields: [field({ path: [''] })] }], /path segments must not be empty/u],
    [[{ type: 'AddFields', fields: [field({ value: 12 })] }], /value must be a string/u],
    [[{ type: 'AddFields', fields: [field({ value_type: 'object' })] }], /value_type must be/u],
    [[{ type: 'RemoveFields' }], /field_pointers must be an array/u],
    [[{ type: 'RemoveFields', field_pointers: [[]] }], /field pointers must not be empty/u],
    [[{ type: 'FlattenFields', flatten_lists: 'true' }], /flatten_lists must be a boolean/u],
    [[{ type: 'DpathFlattenFields' }], /field_path must be an array/u],
    [[{ type: 'DpathFlattenFields', field_path: ['value'], delete_origin_value: 'yes' }], /delete_origin_value/u],
    [[{ type: 'DpathFlattenFields', field_path: ['value'], replace_record: 'yes' }], /replace_record/u],
    [[{ type: 'DpathFlattenFields', field_path: ['value'], key_transformation: {
      type: 'KeyTransformation', prefix: 1 } }], /prefix and suffix must resolve to strings/u],
    [[{ type: 'KeysReplace', old: 'a' }], /old and new must be strings/u],
    [[{ type: 'CustomTransformation', class_name: 'Missing' }], /not loaded/u],
    [[{ type: 'Unknown' }], /Unsupported declarative record transformation/u],
  ];
  for (const [transformations, error] of cases) {
    await assert.rejects(source(transformations).discover({}), error, JSON.stringify(transformations));
  }
  await assert.rejects(source([{ type: 'CustomTransformation', class_name: 'Custom' }],
    new Map([['Custom', class {}]])).discover({}), /must implement transform/u);
});

test('custom transformations receive an isolated record and stream context', async () => {
  class Transform {
    transform(record, context) {
      assert.equal(context.streamName, 'items');
      assert.equal(context.configuration.prefix, 'Hello');
      record.value = context.configuration.prefix + ' ' + record.value;
    }
  }
  const reader = source([{ type: 'CustomTransformation', class_name: 'Transform' }], new Map([['Transform', Transform]]));
  const config = { prefix: 'Hello' };
  const stream = (await reader.discover(config)).streams[0];
  const records = [];
  for await (const message of await reader.read(config, { streams: [{ stream, sync_mode: 'full_refresh',
    destination_sync_mode: 'append' }] })) if (message.type === 'RECORD') records.push(message.record.data);
  assert.deepEqual(records, [{ id: 1, value: 'Hello User01' }]);
});
