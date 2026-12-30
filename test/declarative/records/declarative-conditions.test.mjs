import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

function manifest() {
  return {
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{
      type: 'DeclarativeStream', name: 'items',
      schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object' } },
      retriever: {
        type: 'SimpleRetriever',
        requester: { type: 'HttpRequester', url: 'https://example.com/items' },
        record_selector: { type: 'RecordSelector',
          extractor: { type: 'DpathExtractor', field_path: ['rows'] },
          record_filter: { type: 'RecordFilter', condition:
            '{%- set enabled = record.get("enabled") -%}{{ enabled }}' } },
      },
      transformations: [{
        type: 'AddFields', condition: '{%- set ok = value is not none and value > 1 -%}{{ ok }}',
        fields: [
          { type: 'AddedFieldDefinition', path: ['first'], value: '{{ record.get("a") }}' },
          { type: 'AddedFieldDefinition', path: ['second'], value: '{{ record.get("b") }}' },
        ],
      }],
    }],
  };
}

async function read(definition, client) {
  const source = new DeclarativeManifestSource(definition, { client });
  const catalog = await source.discover({});
  const records = [];
  for await (const message of await source.read({}, { streams: [{
    stream: catalog.streams[0], sync_mode: 'full_refresh', destination_sync_mode: 'append',
  }] })) {
    if (message.type === 'RECORD') records.push(message.record.data);
  }
  return records;
}

test('renders block conditions for record filtering and each added field', async () => {
  const client = new HttpClient({ maxRetries: 0, fetcher: async () => Response.json({ rows: [
    { id: 'keep', enabled: true, a: 1, b: 2 }, { id: 'drop', enabled: false, a: 3, b: 4 },
  ] }) });
  assert.deepEqual(await read(manifest(), client), [{ id: 'keep', enabled: true, a: 1, b: 2, second: 2 }]);
});

test('renders block predicates for HTTP errors', async () => {
  const definition = manifest();
  definition.streams[0].retriever.requester.error_handler = {
    type: 'DefaultErrorHandler', response_filters: [{ type: 'HttpResponseFilter', action: 'FAIL',
      predicate: '{%- set code = response.get("code") -%}{{ code == "invalid" }}',
      error_message: 'Fixture rejected the request', failure_type: 'config_error' }],
  };
  const client = new HttpClient({ maxRetries: 0, fetcher: async () => Response.json({ code: 'invalid' }, { status: 400 }) });
  await assert.rejects(read(definition, client), /Fixture rejected the request/u);
});
