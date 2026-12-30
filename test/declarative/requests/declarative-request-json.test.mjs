import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';
import { renderJinjaMapping } from '../../../dist/connectors/jinja.js';

test('interpolates nested request mappings using Python literal values', () => {
  const mapping = {
    filter: '{"property": "object", "value": "page"}',
    nested: "{'items': [1, True, None], 'enabled': False}",
    number: '{{ config.number }}',
    explicitString: "{% if config.enabled %}'123'{% endif %}",
    jsonString: '{{ config.object | string }}',
    '{{ config.key }}': ['None', '', { removed: 'None', kept: 'false' }],
    removed: null,
    unsafe: "{'value': __import__('os')}",
    date: '2024-01-01',
  };
  assert.deepEqual(renderJinjaMapping(mapping, { config: {
    number: '123', enabled: true, object: { count: 2, active: true }, key: 'renamed',
  } }), {
    filter: { property: 'object', value: 'page' },
    nested: { items: [1, true, null], enabled: false },
    number: 123,
    explicitString: '123',
    jsonString: '{"count": 2, "active": true}',
    renamed: [null, null, { kept: 'false' }],
    unsafe: "{'value': __import__('os')}",
    date: '2024-01-01',
  });
});

test('sends interpolated objects in declarative JSON request bodies', async () => {
  const client = new HttpClient({ maxRetries: 0, fetcher: async (_url, init) => {
    assert.deepEqual(JSON.parse(init.body), {
      sort: { direction: 'descending' }, variables: { count: 3 },
    });
    return Response.json({ rows: [{ id: 1 }] });
  } });
  const source = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items',
      schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object' } },
      retriever: { type: 'SimpleRetriever',
        requester: { type: 'HttpRequester', url: 'https://example.com/items', http_method: 'POST',
          request_body_json: { sort: '{"direction": "descending"}', variables: { count: '{{ config.count }}', optional: 'None' } } },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } },
      },
    }],
  }, { client });
  const catalog = await source.discover({ count: 3 });
  const records = [];
  for await (const message of await source.read({ count: 3 }, { streams: [{
    stream: catalog.streams[0], sync_mode: 'full_refresh', destination_sync_mode: 'append',
  }] })) {
    if (message.type === 'RECORD') records.push(message.record.data);
  }
  assert.deepEqual(records, [{ id: 1 }]);
});
