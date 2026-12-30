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

test('combines changes from multiple incremental parent routers', async () => {
  const parents = { accounts: [{ id: 'a', seq: 1 }, { id: 'b', seq: 2 }],
    regions: [{ id: 'us', seq: 1 }, { id: 'eu', seq: 2 }] };
  const requests = [];
  let revision = 1;
  const child = { type: 'DeclarativeStream', name: 'child', incremental_sync: cursor,
    schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object' } },
    retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/child',
      request_parameters: { account: '{{ stream_partition.account }}', region: '{{ stream_partition.region }}' } },
    record_selector: selector, partition_router: [['accounts', 'account'], ['regions', 'region']].map(([name, field]) => ({
      type: 'SubstreamPartitionRouter', parent_stream_configs: [{ type: 'ParentStreamConfig',
        stream: parent(name), parent_key: 'id', partition_field: field, incremental_dependency: true }],
    })) } };
  const source = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['child'] }, streams: [child],
  }, { client: new HttpClient({ maxRetries: 0, fetcher: async (input) => {
    const url = new URL(input), name = url.pathname.slice(1);
    if (Object.hasOwn(parents, name)) {
      const since = Number(url.searchParams.get('since') ?? 0);
      return Response.json({ rows: parents[name].filter((row) => row.seq > since) });
    }
    const account = url.searchParams.get('account'), region = url.searchParams.get('region');
    requests.push(account + '-' + region);
    return Response.json({ rows: [{ id: account + '-' + region,
      seq: revision }] });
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
  assert.deepEqual(first.records.sort(), ['a-eu', 'a-us', 'b-eu', 'b-us']);
  assert.deepEqual(first.checkpoint.stream.stream_state.parent_state, { accounts: { seq: 2 }, regions: { seq: 2 } });
  assert.deepEqual(requests.sort(), ['a-eu', 'a-us', 'b-eu', 'b-us']);
  parents.accounts[0].seq = 3;
  revision = 3;
  requests.length = 0;
  const next = await read([first.checkpoint]);
  assert.deepEqual(next.records.sort(), ['a-eu', 'a-us']);
  assert.deepEqual(requests.sort(), ['a-eu', 'a-us']);
  assert.deepEqual(next.checkpoint.stream.stream_state.parent_state, { accounts: { seq: 3 }, regions: { seq: 2 } });
  parents.accounts[1].seq = 4;
  parents.regions[1].seq = 3;
  revision = 5;
  requests.length = 0;
  const third = await read([next.checkpoint]);
  assert.deepEqual(third.records.sort(), ['a-eu', 'b-eu', 'b-us']);
  assert.deepEqual(requests.sort(), ['a-eu', 'b-eu', 'b-us']);
  assert.deepEqual(third.checkpoint.stream.stream_state.parent_state, { accounts: { seq: 4 }, regions: { seq: 3 } });
  requests.length = 0;
  const idle = await read([third.checkpoint]);
  assert.deepEqual(idle.records, []);
  assert.deepEqual(requests, []);
});
