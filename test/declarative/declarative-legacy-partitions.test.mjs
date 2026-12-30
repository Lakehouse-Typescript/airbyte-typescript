import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../dist/connectors/declarative.js';
import { HttpClient } from '../../dist/connectors/http.js';

const selector = { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } };
const requester = (path, request_parameters) => ({ type: 'HttpRequester',
  url: 'https://example.com/' + path, ...(request_parameters ? { request_parameters } : {}) });
const parent = { type: 'DeclarativeStream', name: 'tenants', json_schema: { type: 'object' },
  retriever: { type: 'SimpleRetriever', requester: requester('tenants'), record_selector: selector } };
const router = { type: 'SubstreamPartitionRouter', parent_stream_configs: [{
  type: 'ParentStreamConfig', stream: parent, parent_key: 'id', partition_field: 'tenant',
}] };
const cursor = { type: 'DatetimeBasedCursor', cursor_field: 'updated_at',
  datetime_format: '%Y-%m-%dT%H:%M:%SZ', start_datetime: '2024-01-01T00:00:00Z',
  end_datetime: '2024-01-02T00:00:00Z' };

function source(partition_router = router, incremental_sync = cursor) {
  const requests = [];
  const reader = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
      incremental_sync, state_migrations: [{ type: 'LegacyToPerPartitionStateMigration' }],
      retriever: { type: 'SimpleRetriever', partition_router, record_selector: selector,
        requester: requester('items', { tenant: '{{ stream_partition.tenant }}',
          start: '{{ stream_interval.start_time }}' }) } }],
  }, { client: new HttpClient({ maxRetries: 0, fetcher: async (input) => {
    const url = new URL(input);
    if (url.pathname === '/tenants') return Response.json({ rows: [{ id: 'a' }, { id: 'b' }] });
    requests.push(Object.fromEntries(url.searchParams));
    return Response.json({ rows: [] });
  } }) });
  return { reader, requests };
}

test('migrates legacy parent cursors into partition checkpoints before fetching', async () => {
  const { reader, requests } = source();
  const catalog = await reader.discover({});
  const configured = { streams: [{ stream: catalog.streams[0], sync_mode: 'incremental',
    destination_sync_mode: 'append', cursor_field: ['updated_at'] }] };
  const legacy = { a: { updated_at: '2024-01-01T12:00:00Z' }, b: { updated_at: '2024-01-01T18:00:00Z' } };
  const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: legacy } };
  const messages = [];
  for await (const message of await reader.read({}, configured, [state])) messages.push(message);
  assert.equal(messages[0].type, 'STATE');
  const migrated = messages[0].state.stream.stream_state;
  assert.deepEqual(migrated.states, [
    { partition: { tenant: 'a' }, cursor: legacy.a },
    { partition: { tenant: 'b' }, cursor: legacy.b },
  ]);
  assert.deepEqual(requests.map(({ tenant, start }) => [tenant, start]), [
    ['a', '2024-01-01T12:00:00Z'], ['b', '2024-01-01T18:00:00Z'],
  ]);
  assert.deepEqual(state.stream.stream_state, legacy);
  const final = messages.filter((message) => message.type === 'STATE').at(-1).state;
  assert.equal(final.stream.stream_state.states.length, 2);
  for (const entry of final.stream.stream_state.states) assert.deepEqual(entry.partition.parent_slice, {});
  requests.length = 0;
  const resumed = [];
  for await (const message of await reader.read({}, configured, [final])) resumed.push(message);
  assert.deepEqual(requests.map(({ tenant, start }) => [tenant, start]), [
    ['a', '2024-01-01T12:00:00Z'], ['b', '2024-01-01T18:00:00Z'],
  ]);
  assert.equal(resumed.filter((message) => message.type === 'STATE').at(-1).state.stream.stream_state.states.length, 2);
});

test('does not apply an unscoped legacy cursor to a nested parent partition', async () => {
  const nested = structuredClone(router);
  nested.parent_stream_configs[0].stream.retriever.partition_router = {
    type: 'ListPartitionRouter', cursor_field: 'region', values: ['eu', 'us'],
  };
  const { reader, requests } = source(nested);
  const catalog = await reader.discover({});
  const configured = { streams: [{ stream: catalog.streams[0], sync_mode: 'incremental',
    destination_sync_mode: 'append', cursor_field: ['updated_at'] }] };
  const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' },
    stream_state: { a: { updated_at: '2024-01-01T12:00:00Z' } } } };
  for await (const _ of await reader.read({}, configured, [state])) {}
  assert.equal(requests.length, 4);
  assert.ok(requests.every(({ start }) => start === '2024-01-01T00:00:00Z'));
});

test('validates the cursor and router required for legacy migration', async () => {
  const noCursor = source(router, { type: 'IncrementingCountCursor', cursor_field: 'id', start_value: 0 });
  await assert.rejects(noCursor.reader.discover({}), /requires a top-level datetime cursor_field/u);
  const list = source({ type: 'ListPartitionRouter', cursor_field: 'tenant', values: ['a'] });
  await assert.rejects(list.reader.discover({}), /requires a partition router/u);
});
