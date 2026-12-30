import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';

function source(loader, options = {}) {
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', schema_loader: loader,
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: [] } } } }],
  }, options);
}

async function schema(loader, options, config = {}) {
  return (await source(loader, options).discover(config)).streams[0].json_schema;
}

test('loads and merges local schemas while preserving earlier definitions', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-schema-loader-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  await writeFile(join(directory, 'items.json'), JSON.stringify({ type: 'object', required: ['id'],
    properties: { id: { type: 'integer' }, name: { type: 'string' } } }));
  const merged = await schema([
    { type: 'JsonFileSchemaLoader' },
    { type: 'InlineSchemaLoader', schema: { required: ['id', 'active'], description: 'Items',
      properties: { id: { type: 'string' }, active: { type: 'boolean' } } } },
  ], { baseDirectory: directory });
  assert.deepEqual(merged, { type: 'object', required: ['id', 'active'], description: 'Items',
    properties: { id: { type: 'integer' }, name: { type: 'string' }, active: { type: 'boolean' } } });
  assert.deepEqual(await schema({ type: 'JsonFileSchemaLoader', file_path: '{{ config.file }}' },
    { baseDirectory: directory }, { file: 'items.json' }),
  { type: 'object', required: ['id'], properties: { id: { type: 'integer' }, name: { type: 'string' } } });
});

test('reports invalid, missing and out-of-directory schema files', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-schema-errors-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  await writeFile(join(directory, 'invalid.json'), '{');
  await writeFile(join(directory, 'array.json'), '[]');
  for (const [file_path, error] of [
    ['../outside.json', /stay within the connector directory/u],
    [join(directory, 'invalid.json'), /stay within the connector directory/u],
    ['missing.json', /Unable to read schema file/u],
    ['invalid.json', /must contain valid JSON/u],
    ['array.json', /stream schema/u],
  ]) await assert.rejects(schema({ type: 'JsonFileSchemaLoader', file_path }, { baseDirectory: directory }), error);
  await assert.rejects(schema({ type: 'UnknownSchemaLoader' }), /Unsupported schema loader/u);
});

test('uses synchronous custom schema loaders and rejects invalid implementations', async () => {
  const contexts = [];
  class Custom {
    constructor(context) { contexts.push(context); }
    getJsonSchema() { return { type: 'object', properties: { [contexts.at(-1).parameters.field]: { type: 'string' } } }; }
  }
  const loader = { type: 'CustomSchemaLoader', class_name: 'Custom', parameters: { field: '{{ config.field }}' } };
  const options = { customSchemaLoaderClasses: new Map([['Custom', Custom]]) };
  assert.deepEqual(await schema(loader, options, { field: 'title' }),
    { type: 'object', properties: { title: { type: 'string' } } });
  assert.equal(contexts[0].streamName, 'items');
  assert.deepEqual(contexts[0].configuration, { field: 'title' });
  for (const [implementation, error] of [
    [class {}, /must implement getJsonSchema/u],
    [class { async getJsonSchema() { throw new Error('failed'); } }, /must be synchronous/u],
    [class { getJsonSchema() { return []; } }, /CustomSchemaLoader result/u],
  ]) await assert.rejects(schema(loader, { customSchemaLoaderClasses: new Map([['Custom', implementation]]) }, { field: 'title' }), error);
  await assert.rejects(schema(loader), /Custom schema loader class Custom is not loaded/u);
});
