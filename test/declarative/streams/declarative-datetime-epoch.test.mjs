import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { DeclarativeManifestSource, loadDeclarativeSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';
import { renderJinjaValue } from '../../../dist/connectors/jinja.js';

const now = Date.parse('2024-01-02T12:34:56Z');

async function withClock(action) {
  const original = Date.now;
  Date.now = () => now;
  try { return await action(); } finally { Date.now = original; }
}

async function readIncremental(source, config, name) {
  const catalog = await source.discover(config);
  const stream = catalog.streams.find((entry) => entry.name === name);
  const messages = [];
  for await (const message of await source.read(config, { streams: [{
    stream, sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: ['updated_at'],
  }] })) messages.push(message);
  return messages;
}

test('aliases stream_interval to the complete stream slice', () => {
  const slice = { start_time: '1704153600', group: 'one' };
  assert.equal(renderJinjaValue('{{ stream_interval.start_time }}', { stream_slice: slice }), '1704153600');
  assert.equal(renderJinjaValue('{{ stream_interval["group"] }}', { stream_slice: slice }), 'one');
});

test('renders epoch cursor boundaries once for ISO and relative datetime inputs', async () => withClock(async () => {
  for (const [start, end, expectedStart, expectedEnd] of [
    [{ type: 'MinMaxDatetime', datetime: '{{ config.start }}', datetime_format: '%Y-%m-%dT%H:%M:%SZ' },
      { type: 'MinMaxDatetime', datetime: "{{ now_utc().strftime('%Y-%m-%dT%H:%M:%SZ') }}", datetime_format: '%Y-%m-%dT%H:%M:%SZ' },
      Date.parse('2024-01-02T00:00:00Z') / 1000, now / 1000],
    ['{{ day_delta(-1) }}', '{{ now_utc() }}', (now - 86_400_000) / 1000, now / 1000],
    ['1704153600', '1704198896', 1704153600, 1704198896],
  ]) {
    const requests = [];
    const client = new HttpClient({ maxRetries: 0, fetcher: async (_url, init) => {
      requests.push(JSON.parse(init.body));
      return Response.json({ rows: [] });
    } });
    const source = new DeclarativeManifestSource({
      spec: { type: 'Spec', connection_specification: { type: 'object' } },
      check: { type: 'CheckStream', stream_names: ['items'] },
      streams: [{ type: 'DeclarativeStream', name: 'items',
        schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object' } },
        incremental_sync: { type: 'DatetimeBasedCursor', cursor_field: 'updated_at', datetime_format: '%s',
          start_datetime: start, end_datetime: end },
        retriever: { type: 'SimpleRetriever',
          requester: { type: 'HttpRequester', url: 'https://example.com/items', http_method: 'POST',
            request_body_json: { start: '{{ stream_interval.start_time }}', end: '{{ stream_interval.end_time }}' } },
          record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } },
        },
      }],
    }, { client });
    await readIncremental(source, { start: '2024-01-02T00:00:00Z' }, 'items');
    assert.deepEqual(requests, [{ start: expectedStart, end: expectedEnd }]);
  }
}));

test('reads the current Intercom window with structured search filters', async () => withClock(async () => {
  const requests = [];
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url, init) => {
    requests.push({ path: new URL(url).pathname, body: JSON.parse(init.body) });
    return Response.json({ data: [
      { id: 'old', updated_at: 1704153599 },
      { id: 'current', updated_at: 1704153600 },
      { id: 'future', updated_at: now / 1000 + 1 },
    ], pages: {} });
  } });
  const source = await loadDeclarativeSource(fileURLToPath(new URL('../../../dist/connectors/intercom/manifest.yaml', import.meta.url)), { client });
  const messages = await readIncremental(source, { access_token: 'local', start_date: '2024-01-02T00:00:00Z' }, 'contacts');
  assert.equal(requests.length, 1);
  assert.equal(requests[0].path, '/contacts/search');
  assert.deepEqual(requests[0].body.sort, { field: 'updated_at', order: 'ascending' });
  assert.deepEqual(requests[0].body.query, { operator: 'AND', value: [
    { operator: 'OR', value: [
      { field: 'updated_at', operator: '>', value: 1704153600 },
      { field: 'updated_at', operator: '=', value: 1704153600 },
    ] },
    { field: 'updated_at', operator: '<', value: 1704326400 },
  ] });
  assert.deepEqual(messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data.id), ['current']);
  assert.equal(messages.filter((message) => message.type === 'STATE').at(-1).state.stream.stream_state.updated_at, 1704153600);
}));
