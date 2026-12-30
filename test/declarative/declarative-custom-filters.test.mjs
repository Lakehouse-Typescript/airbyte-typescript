import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../dist/connectors/declarative.js';
import { HttpClient } from '../../dist/connectors/http.js';

function source(Filter, class_name = 'Filter') {
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] },
          record_filter: { type: 'CustomRecordFilter', class_name, $parameters: { minimum: '{{ config.minimum }}' } } } } }],
  }, { customRecordFilterClasses: new Map([['Filter', Filter]]),
    client: new HttpClient({ maxRetries: 0, fetcher: async () => Response.json({ rows: [{ id: 1 }, { id: 2 }, { id: 3 }] }) }) });
}

async function read(reader) {
  const config = { minimum: 2 };
  const catalog = await reader.discover(config);
  const records = [];
  for await (const message of await reader.read(config, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') records.push(message.record.data);
  }
  return records;
}

test('accepts synchronous and asynchronous custom filter results', async () => {
  class Sync {
    constructor({ parameters }) { this.minimum = parameters.minimum; }
    filterRecords(records, context) {
      assert.equal(context.streamName, 'items');
      assert.equal(context.configuration.minimum, this.minimum);
      return new Set(records.filter((record) => record.id >= this.minimum));
    }
  }
  class Async {
    async *filterRecords(records) {
      for (const record of records) if (record.id !== 2) yield record;
    }
  }
  assert.deepEqual(await read(source(Sync)), [{ id: 2 }, { id: 3 }]);
  assert.deepEqual(await read(source(Async)), [{ id: 1 }, { id: 3 }]);
});

test('reports invalid custom filter contracts and results', async () => {
  for (const [Filter, name, error] of [
    [class {}, 'Missing', /not loaded/u],
    [class {}, 'Filter', /must implement filterRecords/u],
    [class { filterRecords() { return null; } }, 'Filter', /must return an iterable/u],
    [class { filterRecords() { return {}; } }, 'Filter', /must return an iterable/u],
    [class { filterRecords() { return [1]; } }, 'Filter', /filtered record/u],
  ]) await assert.rejects(read(source(Filter, name)), error);
});
