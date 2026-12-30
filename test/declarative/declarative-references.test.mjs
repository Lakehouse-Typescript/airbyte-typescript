import assert from 'node:assert/strict';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { DeclarativeManifestSource, loadDeclarativeSourceFromManifest } from '../../dist/connectors/declarative.js';
import { HttpClient } from '../../dist/connectors/http.js';
import { ConfigurationError } from '../../dist/core/errors.js';

function manifest() {
  return {
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    definitions: {
      streams: [{
        type: 'DeclarativeStream',
        name: 'items',
        schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object' } },
        retriever: {
          type: 'SimpleRetriever',
          requester: { type: 'HttpRequester', url: 'https://example.com/items' },
          record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: [] } },
        },
      }],
    },
    streams: ['#/definitions/streams/0'],
  };
}

test('resolves shorthand references and array indices', async () => {
  const source = new DeclarativeManifestSource(manifest());
  const catalog = await source.discover({});
  assert.deepEqual(catalog.streams.map((stream) => stream.name), ['items']);
});

test('allows a repeated reference when its overrides terminate expansion', () => {
  const definition = manifest();
  definition.definitions.streams[0].extra = {
    $ref: '#/definitions/streams/0',
    extra: null,
  };
  assert.doesNotThrow(() => new DeclarativeManifestSource(definition));
});

test('rejects circular references and missing targets', () => {
  const definition = manifest();
  definition.definitions.streams[0].extra = { $ref: '#/definitions/streams/0' };
  assert.throws(() => new DeclarativeManifestSource(definition), ConfigurationError);
  assert.throws(
    () => new DeclarativeManifestSource({ ...manifest(), streams: ['#/definitions/missing'] }),
    /reference was not found/u,
  );
});

test('discovers streams with unavailable custom transformations and reports them when used', async () => {
  const definition = manifest();
  definition.definitions.streams[0].transformations = [
    { type: 'CustomTransformation', class_name: 'source_fixture.components.MissingTransformation' },
  ];
  const client = new HttpClient({ maxRetries: 0, fetcher: async () => Response.json([{ id: 1 }]) });
  const source = await loadDeclarativeSourceFromManifest(definition, { client });
  const catalog = await source.discover({});
  assert.deepEqual(catalog.streams.map((stream) => stream.name), ['items']);
  const configured = { streams: [{ stream: catalog.streams[0], sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
  await assert.rejects(async () => {
    for await (const _message of await source.read({}, configured)) {}
  }, /Could not load local module for custom transformation source_fixture\.components\.MissingTransformation/u);
});

test('reports unavailable custom schema loaders during discovery', async () => {
  const definition = manifest();
  definition.definitions.streams[0].schema_loader = {
    type: 'CustomSchemaLoader', class_name: 'source_fixture.components.MissingSchemaLoader',
  };
  const source = await loadDeclarativeSourceFromManifest(definition);
  await assert.rejects(() => source.discover({}), /custom schema loader source_fixture\.components\.MissingSchemaLoader/u);
});

test('loads available local custom transformations', async () => {
  const definition = manifest();
  definition.definitions.streams[0].transformations = [
    { type: 'CustomTransformation', class_name: 'source_fixture.declarative-components.MarkRecord' },
  ];
  const client = new HttpClient({ maxRetries: 0, fetcher: async () => Response.json([{ id: 1 }]) });
  const source = await loadDeclarativeSourceFromManifest(definition, {
    client, baseDirectory: fileURLToPath(new URL('../fixtures/', import.meta.url)),
  });
  const catalog = await source.discover({});
  const configured = { streams: [{ stream: catalog.streams[0], sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
  const records = [];
  for await (const message of await source.read({}, configured)) if (message.type === 'RECORD') records.push(message.record.data);
  assert.deepEqual(records, [{ id: 1, marked: true }]);
});
