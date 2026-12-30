import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

function source(requester, fetcher = async () => Response.json({ rows: [] })) {
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items',
        http_method: 'POST', ...requester },
      record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } } }],
  }, { client: new HttpClient({ maxRetries: 0, fetcher }) });
}

test('renders typed request bodies', async () => {
  for (const [type, value, expected] of [
    ['RequestBodyPlainText', 'Hello {{ config.name }}', 'Hello world'],
    ['RequestBodyPlainText', '{{ config.count }}', '3'],
    ['RequestBodyUrlEncodedForm', { tags: ['a', 'b'], count: '{{ config.count }}' }, 'tags=a&tags=b&count=3'],
    ['RequestBodyJsonObject', { nested: { count: '{{ config.count }}' } }, '{"nested":{"count":3}}'],
    ['RequestBodyGraphQL', { query: 'query { items }', variables: { count: '{{ config.count }}' } },
      '{"query":"query { items }","variables":{"count":3}}'],
  ]) {
    const bodies = [];
    const reader = source({ request_body: { type, value } }, async (_url, init) => {
      bodies.push(String(init.body));
      return Response.json({ rows: [{ id: 1 }] });
    });
    const config = { name: 'world', count: 3 };
    const catalog = await reader.discover(config);
    for await (const _ of await reader.read(config, { streams: [{ stream: catalog.streams[0],
      sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {}
    assert.deepEqual(bodies, [expected], type);
  }
});

test('rejects conflicting or invalid request body definitions', async () => {
  for (const [requester, error] of [
    [{ request_body: { type: 'RequestBodyPlainText', value: 1 } }, /value must be a string/u],
    [{ request_body: { type: 'RequestBodyUrlEncodedForm', value: [] } }, /value must be an object/u],
    [{ request_body: { type: 'RequestBodyJsonObject', value: [] } }, /value must be an object/u],
    [{ request_body: { type: 'RequestBodyGraphQL', value: { query: 1 } } }, /value.query must be a string/u],
    [{ request_body: { type: 'Other', value: {} } }, /type Other is not supported/u],
    [{ request_body: { type: 'RequestBodyJsonObject' } }, /requires value/u],
    [{ request_body: { type: 'RequestBodyJsonObject', value: {} }, request_body_json: {} }, /cannot be combined/u],
    [{ request_body_json: {}, request_body_data: {} }, /cannot define both/u],
  ]) await assert.rejects(async () => source(requester).discover({}), error);
});
