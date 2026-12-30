import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

const rows = [{ date: '2024-01-11' }, { date: '2024-01-09' }, { date: '2024-01-04' }];

for (const custom of [false, true]) test(`${custom ? 'custom' : 'HTTP'} data feed stops at the time boundary`, async () => {
  let requests = 0;
  class Rows { async *readRecords() { yield* rows; } }
  const source = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
      incremental_sync: { type: 'DatetimeBasedCursor', cursor_field: 'date', datetime_format: '%Y-%m-%d',
        start_datetime: '2024-01-05', end_datetime: '2024-01-10', step: 'P10D', cursor_granularity: 'P1D', is_data_feed: true },
      retriever: { ...(custom ? { type: 'CustomRetriever', class_name: 'Rows' } : {
        type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
        paginator: { type: 'DefaultPaginator', pagination_strategy: { type: 'PageIncrement', page_size: 3 },
          page_token_option: { type: 'RequestOption', inject_into: 'request_parameter', field_name: 'page' } },
      }), record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } },
    }],
  }, { customRetrieverClasses: new Map([['Rows', Rows]]), client: new HttpClient({ maxRetries: 0,
    fetcher: async () => { requests++; return Response.json({ rows }); } }) });
  const { streams } = await source.discover({});
  const messages = [];
  for await (const message of await source.read({}, { streams: [{ stream: streams[0], sync_mode: 'incremental',
    destination_sync_mode: 'append', cursor_field: ['date'] }] })) messages.push(message);
  assert.deepEqual(messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data), [rows[1]]);
  assert.equal(requests, custom ? 0 : 1);
  assert.equal(messages.at(-1).type, 'STATE');
});
