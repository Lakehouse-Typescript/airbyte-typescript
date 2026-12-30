import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

const path = (field) => ({ type: 'DpathExtractor', field_path: [field] });
const combined = (extractors, extra = {}) => ({ type: 'CombinedExtractor', extractors, ...extra });

async function read(extractor, { classes = {}, fetcher, paginator } = {}) {
  const reader = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
        record_selector: { type: 'RecordSelector', extractor }, ...(paginator ? { paginator } : {}) } }],
  }, { customRecordExtractorClasses: new Map(Object.entries(classes)),
    client: new HttpClient({ maxRetries: 0, fetcher: fetcher ?? (async () => Response.json({})) }) });
  const catalog = await reader.discover({});
  const records = [];
  for await (const message of await reader.read({}, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') records.push(message.record.data);
  }
  return records;
}

test('validates extractor contracts and streaming combinations', async () => {
  const custom = { type: 'CustomRecordExtractor', class_name: 'Custom' };
  const csv = { type: 'ResponseToFileExtractor' };
  for (const [extractor, classes, error] of [
    [{ type: 'Unknown' }, {}, /not supported/u],
    [combined([]), {}, /at least one extractor/u],
    [combined([path('a')], { mode: 'all' }), {}, /union or first_match/u],
    [combined([path('a')], { skip_empty_records: 'true' }), {}, /must be a boolean/u],
    [{ ...csv, preserve_na_values: 'true' }, {}, /preserve_na_values must be a boolean/u],
    [combined([csv, csv]), {}, /one streaming response extractor/u],
    [custom, {}, /not loaded/u],
    [custom, { Custom: class {} }, /must implement extractRecords/u],
    [custom, { Custom: class { extractRecords() { return null; } } }, /must return an iterable/u],
  ]) await assert.rejects(read(extractor, { classes }), error);
});

test('first-match extraction retains page counts when every record is empty', async () => {
  const pages = [];
  const records = await read(combined([path('first'), path('second')], { mode: 'first_match', skip_empty_records: true }), {
    paginator: { type: 'DefaultPaginator', pagination_strategy: { type: 'PageIncrement', page_size: 2 },
      page_token_option: { type: 'RequestOption', inject_into: 'request_parameter', field_name: 'page' } },
    fetcher: async (input) => {
      const page = Number(new URL(input).searchParams.get('page') ?? 0);
      pages.push(page);
      return Response.json(page === 0 ? { first: [{}, {}], second: [] } : { first: [], second: [{ id: 1 }] });
    },
  });
  assert.deepEqual(pages, [0, 1]);
  assert.deepEqual(records, [{ id: 1 }]);
});
