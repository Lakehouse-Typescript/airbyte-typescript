import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpClient, HttpStream } from '../../dist/connectors/http.js';
import { DeclarativeManifestSource } from '../../dist/connectors/declarative.js';

function handler() {
  return { maxRetries: 0, maxTimeMs: 0, resolve: ({ response }) => ({
    action: response?.status === 413 ? 'SPLIT_REQUEST_WINDOW' : response?.ok ? 'SUCCESS' : 'FAIL',
    message: 'Window exceeds the API limit',
  }) };
}

test('bounds repeated window splits in both checks and reads', async () => {
  for (const operation of ['check', 'read']) {
    let requests = 0;
    const client = new HttpClient({ maxRetries: 0, fetcher: async () => {
      requests += 1;
      return new Response('too large', { status: 413 });
    } });
    const stream = new HttpStream({ name: 'items', jsonSchema: { type: 'object' },
      url: () => 'https://example.com/items', errorHandler: handler(),
      requestWindowSplitting: { failureMessage: 'Reduce the configured date range.',
        splitSlice: (slice) => [slice, slice] } });
    const operationPromise = operation === 'check' ? stream.check(client, {}) : (async () => {
      for await (const _ of stream.readRecords(client, {}, {}, undefined)) assert.fail('Unexpected record');
    })();
    await assert.rejects(operationPromise, /within 10 levels.*Reduce the configured date range/u);
    assert.equal(requests, 11);
  }
});

test('reports the smallest supported declarative window without advancing state', async () => {
  const calls = [];
  const time = (n) => `2025-01-01T00:00:0${n}Z`;
  const source = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
      incremental_sync: { type: 'DatetimeBasedCursor', cursor_field: 'date', datetime_format: '%Y-%m-%dT%H:%M:%SZ',
        start_datetime: time(0), end_datetime: time(7), step: 'PT8S', cursor_granularity: 'PT1S',
        start_time_option: { type: 'RequestOption', inject_into: 'request_parameter', field_name: 'start' },
        end_time_option: { type: 'RequestOption', inject_into: 'request_parameter', field_name: 'end' } },
      retriever: { type: 'SimpleRetriever',
        requester: { type: 'HttpRequester', url: 'https://example.com/items', error_handler: { type: 'DefaultErrorHandler',
          max_retries: 0, response_filters: [{ type: 'HttpResponseFilter', action: 'SPLIT_REQUEST_WINDOW', http_codes: [413] }] } },
        request_window_splitting: { type: 'RequestWindowSplitting', min_split_window: 'PT1S',
          failure_message: 'Choose a shorter date range.' },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } },
    }],
  }, { client: new HttpClient({ maxRetries: 0, fetcher: async (input) => {
    const query = new URL(input).searchParams;
    calls.push([query.get('start'), query.get('end')]);
    return new Response('too large', { status: 413 });
  } }) });
  const catalog = await source.discover({});
  await assert.rejects(async () => {
    for await (const message of await source.read({}, { streams: [{ stream: catalog.streams[0], sync_mode: 'incremental',
      destination_sync_mode: 'append' }] })) {
      assert.notEqual(message.type, 'STATE');
      assert.notEqual(message.type, 'RECORD');
    }
  }, /smallest supported size.*Choose a shorter date range/u);
  assert.deepEqual(calls, [[time(0), time(7)], [time(0), time(3)], [time(0), time(1)]]);
});
