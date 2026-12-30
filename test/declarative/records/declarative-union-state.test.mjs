import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

const cursor = { type: 'IncrementingCountCursor', cursor_field: 'seq', start_value: 0,
  start_value_option: { type: 'RequestOption', inject_into: 'request_parameter', field_name: 'since' } };
const selector = { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } };
const parent = (name) => ({ type: 'DeclarativeStream', name, incremental_sync: cursor,
  schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object' } },
  retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/' + name },
    record_selector: selector } });

test('unions incremental parent partitions and retains each parent checkpoint', async () => {
  const parents = {
    a: [{ id: 'one', seq: 1 }, { id: 'shared', seq: 2 }],
    b: [{ id: 'shared', seq: 1 }, { id: 'two', seq: 2 }],
  };
  const revisions = { one: 1, shared: 1, two: 1, three: 1 };
  const requests = [];
  const child = { type: 'DeclarativeStream', name: 'child', incremental_sync: cursor,
    schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object' } },
    retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/child',
      request_parameters: { parent: '{{ stream_partition.id }}' } }, record_selector: selector,
    partition_router: { type: 'UnionPartitionRouter', partition_field: 'id',
      partition_routers: ['a', 'b'].map((name) => ({ type: 'SubstreamPartitionRouter',
        parent_stream_configs: [{ type: 'ParentStreamConfig', stream: parent(name), parent_key: 'id',
          partition_field: 'id', incremental_dependency: true }] })) } } };
  const source = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['child'] }, streams: [child],
  }, { client: new HttpClient({ maxRetries: 0, fetcher: async (input) => {
    const url = new URL(input);
    const name = url.pathname.slice(1);
    if (Object.hasOwn(parents, name)) {
      const since = Number(url.searchParams.get('since') ?? 0);
      return Response.json({ rows: parents[name].filter((row) => row.seq > since) });
    }
    const id = url.searchParams.get('parent');
    requests.push(id);
    return Response.json({ rows: [{ id, seq: revisions[id] }] });
  } }) });
  const catalog = await source.discover({});
  const configured = { streams: [{ stream: catalog.streams[0], sync_mode: 'incremental',
    destination_sync_mode: 'append', cursor_field: ['seq'] }] };
  async function read(state) {
    let checkpoint;
    const records = [];
    for await (const message of await source.read({}, configured, state)) {
      if (message.type === 'RECORD') records.push(message.record.data.id);
      if (message.type === 'STATE') checkpoint = message.state;
    }
    return { records, checkpoint };
  }
  const first = await read();
  assert.deepEqual(first.records, ['one', 'shared', 'two']);
  assert.equal(first.checkpoint.stream.stream_state.parent_state.a.seq, 2);
  assert.equal(first.checkpoint.stream.stream_state.parent_state.b.seq, 2);
  parents.a.push({ id: 'shared', seq: 3 });
  parents.b.push({ id: 'three', seq: 3 });
  revisions.shared = 3;
  revisions.three = 3;
  requests.length = 0;
  const next = await read([first.checkpoint]);
  assert.deepEqual(next.records, ['shared', 'three']);
  assert.deepEqual(requests, ['shared', 'three']);
  assert.equal(next.checkpoint.stream.stream_state.parent_state.a.seq, 3);
  assert.equal(next.checkpoint.stream.stream_state.parent_state.b.seq, 3);
  requests.length = 0;
  const idle = await read([next.checkpoint]);
  assert.deepEqual(idle.records, []);
  assert.deepEqual(requests, []);
});
