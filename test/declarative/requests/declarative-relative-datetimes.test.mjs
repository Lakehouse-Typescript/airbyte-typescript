import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

async function windowAt(now, start_datetime, end_datetime = '{{ now_utc() }}') {
  const requests = [];
  const original = Date.now;
  Date.now = () => Date.parse(now);
  try {
    const reader = new DeclarativeManifestSource({
      spec: { type: 'Spec', connection_specification: { type: 'object' } },
      check: { type: 'CheckStream', stream_names: ['items'] },
      streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
        incremental_sync: { type: 'DatetimeBasedCursor', cursor_field: 'updated_at',
          datetime_format: '%s', start_datetime, end_datetime },
        retriever: { type: 'SimpleRetriever',
          requester: { type: 'HttpRequester', url: 'https://example.com/items', http_method: 'POST',
            request_body_json: { start: '{{ stream_interval.start_time }}', end: '{{ stream_interval.end_time }}' } },
          record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } } }],
    }, { client: new HttpClient({ maxRetries: 0, fetcher: async (_url, init) => {
      requests.push(JSON.parse(init.body));
      return Response.json({ rows: [] });
    } }) });
    const catalog = await reader.discover({});
    for await (const _ of await reader.read({}, { streams: [{ stream: catalog.streams[0],
      sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: ['updated_at'] }] })) {}
    return requests;
  } finally { Date.now = original; }
}

test('relative calendar offsets clamp to the last day of the target month', async () => {
  for (const [now, expression, expected] of [
    ['2024-03-31T12:00:00Z', '{{ month_delta(-1) }}', '2024-02-29T12:00:00Z'],
    ['2023-03-31T12:00:00Z', '{{ month_delta(-1) }}', '2023-02-28T12:00:00Z'],
    ['2024-02-29T12:00:00Z', '{{ year_delta(-1) }}', '2023-02-28T12:00:00Z'],
    ['2024-01-02T12:00:00Z', '{{ hour_delta(-0.5) }}', '2024-01-02T11:30:00Z'],
    ['2024-01-02T12:00:00Z', "{{ today_utc().strftime('%Y-%m-%dT%H:%M:%SZ') }}", '2024-01-02T00:00:00Z'],
  ]) {
    assert.deepEqual(await windowAt(now, expression), [{
      start: Date.parse(expected) / 1000, end: Date.parse(now) / 1000,
    }]);
  }
  assert.deepEqual(await windowAt('2024-01-31T12:00:00Z', '{{ month_delta(1) }}', '{{ month_delta(2) }}'), []);
});

test('bounds relative dates and rejects fractional calendar offsets', async () => {
  const now = '2024-03-31T12:00:00Z';
  const bounded = { type: 'MinMaxDatetime', datetime: '{{ month_delta(-1) }}',
    min_datetime: '1709294400', max_datetime: '1709380800' };
  assert.deepEqual(await windowAt(now, bounded), [{ start: 1709294400, end: Date.parse(now) / 1000 }]);
  await assert.rejects(windowAt(now, '{{ month_delta(-0.5) }}'), /month and year offsets must be whole numbers/u);
  await assert.rejects(windowAt(now, '{{ year_delta(-0.5) }}'), /month and year offsets must be whole numbers/u);
});
