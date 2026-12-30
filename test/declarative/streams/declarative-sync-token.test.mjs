import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

function fixture({ partitioned = false, response = () => ({ rows: [{ id: 1 }], meta: { token: 'next', complete: true } }),
  cursor = {} } = {}) {
  const requests = [];
  const source = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items',
      json_schema: { type: 'object', properties: { id: { type: 'integer' } } },
      incremental_sync: { type: 'SyncTokenCursor', token_path: ['meta', 'token'], initial_token: 'initial',
        completion_condition: '{{ response.meta.complete }}',
        token_option: { type: 'RequestOption', field_name: 'since', inject_into: 'request_parameter' }, ...cursor },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items',
        ...(partitioned ? { request_parameters: { group: '{{ stream_partition.group }}' } } : {}) },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } },
        ...(partitioned ? { partition_router: { type: 'ListPartitionRouter', cursor_field: 'group', values: ['a', 'b'] } } : {}) },
    }],
  }, { client: new HttpClient({ maxRetries: 0, fetcher: async (input) => {
    const url = new URL(input);
    requests.push({ token: url.searchParams.get('since'), group: url.searchParams.get('group') });
    return Response.json(response(url));
  } }) });
  return { source, requests };
}

async function read(source, saved) {
  const catalog = await source.discover({});
  const state = saved === undefined ? undefined : [{ type: 'STREAM', stream: {
    stream_descriptor: { name: 'items' }, stream_state: saved,
  } }];
  const messages = [];
  for await (const message of await source.read({}, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'incremental', destination_sync_mode: 'append' }] }, state)) messages.push(message);
  return messages;
}

const lastState = (messages) => messages.filter((message) => message.type === 'STATE').at(-1)?.state.stream.stream_state;

test('sync tokens resume only after a completed response', async () => {
  const { source, requests } = fixture();
  const first = lastState(await read(source));
  assert.deepEqual(requests, [{ token: 'initial', group: null }]);
  assert.equal(first.state_type, 'sync_token');
  assert.equal(first.token, 'next');
  assert.ok(Number.isFinite(Date.parse(first.committed_at)));
  const resumed = lastState(await read(source, first));
  assert.equal(requests[1].token, 'next');
  assert.deepEqual(resumed, first);
  const incomplete = fixture({ response: () => ({ rows: [], meta: { token: 'unsafe', complete: false } }) });
  const messages = await read(incomplete.source, first);
  assert.deepEqual(lastState(messages), first);
  assert.equal(incomplete.requests[0].token, 'next');
  const missing = fixture({ response: () => ({ rows: [], meta: { complete: true } }) });
  assert.deepEqual(lastState(await read(missing.source)), {});
  const numeric = fixture({ response: () => ({ rows: [], meta: { token: 42, complete: true } }) });
  assert.equal(lastState(await read(numeric.source)).token, '42');
  const invalid = fixture({ response: () => ({ rows: [], meta: { token: {}, complete: true } }) });
  await assert.rejects(read(invalid.source), /token/u);
});

test('partitioned sync tokens retain separate checkpoints and validate saved state', async () => {
  const { source, requests } = fixture({ partitioned: true, response: (url) => ({
    rows: [], meta: { token: 'next-' + url.searchParams.get('group'), complete: true },
  }) });
  const saved = { state_type: 'sync_token', states: [
    { partition: { group: 'a' }, cursor: { token: 'old-a', committed_at: '2024-01-01T00:00:00Z' } },
    { partition: { group: 'removed' }, cursor: { token: 'old-removed', committed_at: '2024-01-01T00:00:00Z' } },
  ] };
  const state = lastState(await read(source, saved));
  assert.deepEqual(requests, [{ token: 'old-a', group: 'a' }, { token: 'initial', group: 'b' }]);
  assert.deepEqual(state.states.map(({ partition, cursor }) => [partition.group, cursor.token]),
    [['a', 'next-a'], ['b', 'next-b']]);
  for (const invalid of [
    { state_type: 'sync_token', token: 'unpartitioned' },
    { state_type: 'sync_token', states: 'invalid' },
    { state_type: 'sync_token', states: [{ partition: { group: 'a' }, cursor: { token: '' } }] },
  ]) await assert.rejects(read(source, invalid), /Partitioned SyncTokenCursor/u);
  await assert.rejects(read(fixture().source, saved), /Unpartitioned SyncTokenCursor/u);
});
