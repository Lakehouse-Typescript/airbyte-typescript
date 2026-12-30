import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

async function windowFor(datetime, datetime_format, cursorFormat = '%Y-%m-%dT%H:%M:%SZ') {
  const requests = [];
  const reader = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
      incremental_sync: { type: 'DatetimeBasedCursor', cursor_field: 'date', datetime_format: cursorFormat,
        start_datetime: { type: 'MinMaxDatetime', datetime, datetime_format }, end_datetime: '2025-01-01T00:00:00Z' },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items',
        http_method: 'POST', request_body_json: { start: '{{ stream_slice.start_time }}' } },
      record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } } }],
  }, { client: new HttpClient({ maxRetries: 0, fetcher: async (_url, init) => {
    requests.push(JSON.parse(init.body));
    return Response.json({ rows: [] });
  } }) });
  const catalog = await reader.discover({});
  for await (const _ of await reader.read({}, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'incremental', destination_sync_mode: 'append' }] })) {}
  assert.equal(requests.length, 1);
  return requests[0].start;
}

test('parses formatted cursor boundaries using calendar and timezone rules', async () => {
  for (const [value, format, expected] of [
    ['2024 01 1', '%Y %W %w', '2024-01-01T00:00:00Z'],
    ['2023 01 0', '%Y %U %w', '2023-01-01T00:00:00Z'],
    ['2024 02 3', '%Y %W %w', '2024-01-10T00:00:00Z'],
    ['2024 01 0', '%Y %U %w', '2024-01-07T00:00:00Z'],
    ['2024 00 Sunday', '%Y %U %A', '2023-12-31T00:00:00Z'],
    ['2024 01 Mon', '%Y %W %a', '2024-01-01T00:00:00Z'],
    ['2024 02', '%Y %U', '2024-01-01T00:00:00Z'],
    ['2023 53 1', '%Y %U %w', '2024-01-01T00:00:00Z'],
    ['2024 060', '%Y %j', '2024-02-29T00:00:00Z'],
    ['29 February 2024 12:30 PM', '%d %B %Y %I:%M %p', '2024-02-29T12:30:00Z'],
    ['2024-02-29 10:30:00+0230', '%Y-%m-%d %H:%M:%S%z', '2024-02-29T08:00:00Z'],
    ['2024-02-29T10:30:00-02:30', '%FT%T%:z', '2024-02-29T13:00:00Z'],
  ]) assert.equal(await windowFor(value, format), expected, `${format} ${value}`);
});

test('formats fractional epoch boundaries on both sides of 1970', async () => {
  const inputFormat = '%Y-%m-%dT%H:%M:%S.%fZ';
  assert.equal(await windowFor('1969-12-31T23:59:59.500000Z', inputFormat, '%s_as_float'), -0.5);
  assert.equal(await windowFor('1969-12-31T23:59:58.250000Z', inputFormat, '%s_as_float'), -1.75);
  assert.equal(await windowFor('1970-01-01T00:00:00.500000Z', inputFormat, '%s_as_float'), 0.5);
});

test('formats weekday, ordinal and timezone directives consistently', async () => {
  assert.equal(await windowFor('2024-01-01T00:00:00Z', '%Y-%m-%dT%H:%M:%SZ',
    '%a %A %b %B %j %U %W %w %I %p %:z'), 'Mon Monday Jan January 001 00 01 1 12 AM +00:00');
  for (const [value, format] of [
    ['2023 366', '%Y %j'], ['2024 54 1', '%Y %W %w'], ['2024 01 Funday', '%Y %U %A'],
    ['2024-02-29 13:30 AM', '%Y-%m-%d %I:%M %p'], ['2024-02-29 10:30+2460', '%Y-%m-%d %H:%M%z'],
  ]) await assert.rejects(() => windowFor(value, format), /supported datetime format/u);
});

test('parses short years, literal percent signs, timezone names and epoch milliseconds', async () => {
  for (const [value, inputFormat, outputFormat, expected] of [
    ['24%02%29', '%y%%%m%%%d', '%Y%%%m%%%d', '2024%02%29'],
    ['69-01-02', '%y-%m-%d', '%Y-%m-%dT%H:%M:%SZ', '1969-01-02T00:00:00Z'],
    ['2024-02-29 10:30 UTC', '%Y-%m-%d %H:%M %Z', '%Y-%m-%dT%H:%M:%S%:z', '2024-02-29T10:30:00+00:00'],
    ['1704067200123', '%ms', '%Y-%m-%dT%H:%M:%S.%_msZ', '2024-01-01T00:00:00.123Z'],
    ['1704067200.125', '%s_as_float', '%Y-%m-%dT%H:%M:%S.%fZ', '2024-01-01T00:00:00.125000Z'],
  ]) assert.equal(await windowFor(value, inputFormat, outputFormat), expected, `${inputFormat} ${value}`);
});
