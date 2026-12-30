import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../dist/connectors/declarative.js';

function fixture(Retriever, extra = {}) {
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items',
      json_schema: { type: 'object', properties: { id: { type: 'integer' }, label: { type: 'string' } } },
      transformations: [{ type: 'AddFields', fields: [{ type: 'AddedFieldDefinition', path: ['label'], value: '{{ config.label }}' }] }],
      retriever: { type: 'CustomRetriever', class_name: 'ItemsRetriever',
        parameters: { prefix: '{{ config.label }}' }, ...extra,
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: [] } } },
    }],
  }, { customRetrieverClasses: new Map([['ItemsRetriever', Retriever]]) });
}

async function read(source) {
  const config = { label: 'local' };
  const catalog = await source.discover(config);
  const messages = [];
  for await (const message of await source.read(config, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) messages.push(message);
  return messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data);
}

test('custom retrievers receive configuration, run checks and transform records', async () => {
  const calls = [];
  class Retriever {
    constructor(context) { calls.push(['init', context.parameters.prefix, context.streamName, Boolean(context.client)]); }
    async check(context) { calls.push(['check', context.streamName, context.configuration.label]); }
    async *readRecords(context) {
      calls.push(['read', context.streamName, context.syncMode, context.streamSlice]);
      yield { id: 1 };
      yield { id: 2 };
    }
  }
  const source = fixture(Retriever);
  assert.equal((await source.check({ label: 'local' })).status, 'SUCCEEDED');
  assert.deepEqual(await read(source), [{ id: 1, label: 'local' }, { id: 2, label: 'local' }]);
  assert.ok(calls.some((call) => JSON.stringify(call) === JSON.stringify(['init', 'local', 'items', true])));
  assert.ok(calls.some((call) => JSON.stringify(call) === JSON.stringify(['check', 'items', 'local'])));
  assert.ok(calls.some((call) => JSON.stringify(call) === JSON.stringify(['read', 'items', 'full_refresh', {}])));
});

test('custom retriever checks close their iterator and reject incompatible definitions', async () => {
  let closed = false;
  class Retriever {
    async *readRecords() {
      try { yield { id: 1 }; yield { id: 2 }; }
      finally { closed = true; }
    }
  }
  assert.equal((await fixture(Retriever).check({ label: 'local' })).status, 'SUCCEEDED');
  assert.equal(closed, true);
  await assert.rejects(fixture(Retriever, { requester: { type: 'HttpRequester' } }).discover({}),
    /handles retrieval directly/u);
  await assert.rejects(fixture(Retriever, { class_name: 'missing' }).discover({}), /not loaded/u);
  await assert.rejects(read(fixture(class {})), /must implement readRecords/u);
});
