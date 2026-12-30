import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

const cursor = { type: 'DatetimeBasedCursor', cursor_field: 'updated_at', datetime_format: '%Y-%m-%dT%H:%M:%SZ',
  start_datetime: '2024-01-01T00:00:00Z' };
function branch(path, incremental = false) {
  return { type: 'DeclarativeStream', name: 'items', namespace: 'sales', json_schema: { type: 'object' },
    retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/' + path },
      record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } },
    ...(incremental ? { incremental_sync: cursor } : {}) };
}

function fixture(template = {}) {
  const paths = [];
  const source = new DeclarativeManifestSource({ spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] }, streams: [], dynamic_streams: [{
      type: 'DynamicDeclarativeStream', name: 'dynamic_items', stream_template: {
        type: 'StateDelegatingStream', name: 'items', namespace: 'sales', api_retention_period: 'P7D',
        full_refresh_stream: branch('full'), incremental_stream: branch('incremental', true), ...template,
      }, components_resolver: { type: 'ConfigComponentsResolver',
        stream_config: { type: 'StreamConfig', configs_pointer: ['entries'] }, components_mapping: [] },
    }] }, { client: new HttpClient({ maxRetries: 0, fetcher: async (input) => {
      paths.push(new URL(input).pathname);
      return Response.json({ rows: [] });
    } }) });
  return { source, paths };
}

test('dynamic state delegation selects the branch from the saved cursor', async (t) => {
  t.mock.method(Date, 'now', () => Date.parse('2024-01-15T12:00:00Z'));
  const { source, paths } = fixture();
  const config = { entries: [{}] };
  const catalog = await source.discover(config);
  assert.equal(catalog.streams[0].namespace, 'sales');
  for (const [cursor, expected] of [[undefined, '/full'], ['2024-01-10T00:00:00Z', '/incremental'],
    ['2024-01-01T00:00:00Z', '/full'], ['invalid', '/full']]) {
    paths.length = 0;
    const state = cursor === undefined ? undefined : [{ type: 'STREAM', stream: {
      stream_descriptor: { name: 'items', namespace: 'sales' }, stream_state: { updated_at: cursor },
    } }];
    const messages = [];
    for await (const message of await source.read(config, { streams: [{ stream: catalog.streams[0],
      sync_mode: 'incremental', destination_sync_mode: 'append' }] }, state)) messages.push(message);
    assert.deepEqual(paths, [expected]);
    assert.ok(messages.some((message) => message.type === 'STATE'));
  }
});

test('dynamic state delegation validates branch names and namespaces', async () => {
  for (const [template, error] of [
    [{ full_refresh_stream: { ...branch('full'), name: 'other' } }, /branch names must match/u],
    [{ incremental_stream: { ...branch('incremental', true), namespace: 'other' } }, /namespaces must match/u],
    [{ api_retention_period: 'invalid' }, /api_retention_period/u],
  ]) await assert.rejects(fixture(template).source.discover({ entries: [{}] }), error);
  await assert.rejects(fixture().source.discover({ entries: [{}, {}] }), /duplicate stream name/u);
});
