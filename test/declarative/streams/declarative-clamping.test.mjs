import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

const format = '%Y-%m-%dT%H:%M:%SZ';
async function windows(cursor, saved) {
  const requests = [];
  const source = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items',
      schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object',
        properties: { updated_at: { type: 'string' } } } },
      incremental_sync: { type: 'DatetimeBasedCursor', cursor_field: 'updated_at', datetime_format: format,
        start_datetime: '2024-01-01T00:00:00Z', end_datetime: '2024-04-10T12:00:00Z', ...cursor },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items',
        http_method: 'POST', request_body_json: { start: '{{ stream_slice.start_time }}', end: '{{ stream_slice.end_time }}' } },
      record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } },
    }],
  }, { client: new HttpClient({ maxRetries: 0, fetcher: async (_url, init) => {
    requests.push(JSON.parse(init.body));
    return Response.json({ rows: [] });
  } }) });
  const catalog = await source.discover({});
  const state = saved === undefined ? undefined : [{ type: 'STREAM', stream: {
    stream_descriptor: { name: 'items' }, stream_state: { updated_at: saved },
  } }];
  for await (const _ of await source.read({}, { streams: [{ stream: catalog.streams[0], sync_mode: 'incremental',
    destination_sync_mode: 'append' }] }, state)) {}
  return requests;
}

test('Datetime cursors split complete days, weeks and months at their boundaries', async (t) => {
  t.mock.method(Date, 'now', () => Date.parse('2024-04-11T00:00:00Z'));
  assert.deepEqual(await windows({ start_datetime: '2024-04-01T12:00:00Z', end_datetime: '2024-04-04T12:00:00Z',
    clamping: { target: 'DAY' }, cursor_granularity: 'PT1S', step: 'P1D' }), [
    { start: '2024-04-02T00:00:00Z', end: '2024-04-02T23:59:59Z' },
    { start: '2024-04-03T00:00:00Z', end: '2024-04-03T23:59:59Z' },
  ]);
  assert.deepEqual(await windows({ start_datetime: '2024-03-01T00:00:00Z', end_datetime: '2024-04-10T12:00:00Z',
    clamping: { target: 'WEEK', target_details: { weekday: 'MONDAY' } }, cursor_granularity: 'PT1S', step: 'P1W' }), [
    { start: '2024-03-04T00:00:00Z', end: '2024-03-10T23:59:59Z' },
    { start: '2024-03-11T00:00:00Z', end: '2024-03-17T23:59:59Z' },
    { start: '2024-03-18T00:00:00Z', end: '2024-03-24T23:59:59Z' },
    { start: '2024-03-25T00:00:00Z', end: '2024-03-31T23:59:59Z' },
    { start: '2024-04-01T00:00:00Z', end: '2024-04-07T23:59:59Z' },
  ]);
  assert.deepEqual(await windows({ start_datetime: '2024-01-03T10:00:00Z', end_datetime: '2024-04-10T12:00:00Z',
    clamping: { target: 'MONTH' }, cursor_granularity: 'PT1S', step: 'P1M' }), [
    { start: '2024-02-01T00:00:00Z', end: '2024-02-29T23:59:59Z' },
    { start: '2024-03-01T00:00:00Z', end: '2024-03-31T23:59:59Z' },
  ]);
  assert.deepEqual(await windows({ start_datetime: '2024-02-01T12:00:00Z', end_datetime: '2024-04-10T12:00:00Z',
    clamping: { target: 'MONTH' }, cursor_granularity: 'PT1S', step: 'P1M' }), [
    { start: '2024-03-01T00:00:00Z', end: '2024-03-31T23:59:59Z' },
  ]);
  assert.deepEqual(await windows({ start_datetime: '2024-03-25T12:00:00Z', end_datetime: '2024-04-10T12:00:00Z',
    clamping: { target: 'WEEK', target_details: { weekday: 'MONDAY' } }, cursor_granularity: 'PT1S', step: 'P1W' }), [
    { start: '2024-04-01T00:00:00Z', end: '2024-04-07T23:59:59Z' },
  ]);
});

test('Datetime cursor clamping handles empty periods, saved cursors and invalid options', async (t) => {
  t.mock.method(Date, 'now', () => Date.parse('2024-04-11T00:00:00Z'));
  const base = { start_datetime: '2024-04-01T00:00:00Z', end_datetime: '2024-04-04T00:00:00Z',
    clamping: { target: 'DAY' }, cursor_granularity: 'PT1S', step: 'P1D' };
  assert.deepEqual(await windows(base, '2024-04-03T12:00:00Z'), []);
  assert.deepEqual(await windows({ ...base, lookback_window: 'P1D' }, '2024-04-03T12:00:00Z'), [
    { start: '2024-04-03T00:00:00Z', end: '2024-04-03T23:59:59Z' },
  ]);
  assert.deepEqual(await windows({ ...base, cursor_granularity: undefined, step: undefined }), [
    { start: '2024-04-01T00:00:00Z', end: '2024-04-04T00:00:00Z' },
  ]);
  await assert.rejects(windows({ ...base, clamping: { target: 'YEAR' } }), /clamping.target/u);
  await assert.rejects(windows({ ...base, clamping: { target: 'WEEK', target_details: { weekday: 'FUNDAY' } } }),
    /weekday/u);
  await assert.rejects(windows({ ...base, step: 'P0D' }), /step/u);
  await assert.rejects(windows({ ...base, cursor_granularity: 'P2D' }), /granularity/u);
});

test('one-day granularity includes each complete day exactly once', async () => {
  const base = { clamping: { target: 'DAY' }, cursor_granularity: 'P1D', step: 'P1D' };
  for (const days of [1, 2, 3]) {
    assert.deepEqual(await windows({ ...base, end_datetime: '2024-01-0' + (days + 1) + 'T12:00:00Z' }),
      Array.from({ length: days }, (_, index) => {
        const date = '2024-01-0' + (index + 1) + 'T00:00:00Z';
        return { start: date, end: date };
      }));
  }
});
