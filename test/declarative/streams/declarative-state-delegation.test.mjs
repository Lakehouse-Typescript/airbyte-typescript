import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

const cursor = { type: 'DatetimeBasedCursor', cursor_field: 'updated_at', datetime_format: '%Y-%m-%dT%H:%M:%SZ',
  start_datetime: '2024-01-01T00:00:00Z' };
const branch = (path, incremental_sync) => ({ type: 'DeclarativeStream', name: 'items',
  json_schema: { type: 'object', properties: { updated_at: { type: 'string' } } },
  retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/' + path },
    record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } },
  ...(incremental_sync === undefined ? {} : { incremental_sync }) });

function fixture(retention, incremental = cursor) {
  const paths = [];
  const source = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'StateDelegatingStream', name: 'items', api_retention_period: retention,
      full_refresh_stream: branch('full'), incremental_stream: branch('incremental', incremental) }],
  }, { client: new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    paths.push(new URL(url).pathname);
    return Response.json({ rows: [] });
  } }) });
  return { source, paths };
}

async function read(source, saved) {
  const catalog = await source.discover({});
  const state = saved === undefined ? undefined : [{ type: 'STREAM', stream: {
    stream_descriptor: { name: 'items' }, stream_state: { updated_at: saved },
  } }];
  const messages = [];
  for await (const message of await source.read({}, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'incremental', destination_sync_mode: 'append' }] }, state)) messages.push(message);
  return messages;
}

test('State delegation refreshes expired or invalid cursors and resumes recent ones', async (t) => {
  t.mock.method(Date, 'now', () => Date.parse('2024-01-15T12:00:00Z'));
  const { source, paths } = fixture('P7D');
  for (const [saved, path] of [
    [undefined, '/full'], ['2024-01-10T00:00:00Z', '/incremental'],
    ['2024-01-01T00:00:00Z', '/full'], ['invalid', '/full'],
  ]) {
    paths.length = 0;
    const messages = await read(source, saved);
    assert.deepEqual(paths, [path]);
    assert.ok(messages.some((message) => message.type === 'STATE'));
  }
  const defaultPolicy = fixture(undefined);
  await read(defaultPolicy.source, '2024-01-10T00:00:00Z');
  assert.deepEqual(defaultPolicy.paths, ['/incremental']);
});

test('State delegation validates retention and cursor types', async () => {
  await assert.rejects(fixture('invalid').source.discover({}), /api_retention_period/u);
  await assert.rejects(fixture('P7D', { type: 'IncrementingCountCursor', cursor_field: 'id' }).source.discover({}),
    /datetime-based cursors/u);
});
