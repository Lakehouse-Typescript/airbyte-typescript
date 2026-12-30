import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

for (const setting of [undefined, false, true]) {
  test('parent request caching respects use_cache=' + setting, async () => {
    let parentCalls = 0;
    const childCalls = [];
    const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
      const path = new URL(url).pathname;
      if (path === '/parents') {
        parentCalls++;
        return Response.json({ rows: [{ id: 'one' }, { id: 'two' }] });
      }
      childCalls.push(path);
      return Response.json({ rows: [{ id: path }] });
    } });
    const stream = (name, retriever) => ({ type: 'DeclarativeStream', name,
      schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object' } },
      retriever: { type: 'SimpleRetriever',
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } },
        ...retriever } });
    const parent = stream('parents', { requester: { type: 'HttpRequester', url: 'https://example.com/parents',
      ...(setting === undefined ? {} : { use_cache: setting }) } });
    const children = ['first', 'second'].map((name) => stream(name, {
      requester: { type: 'HttpRequester', url: `https://example.com/${name}/{{ stream_slice.parent_id }}` },
      partition_router: { type: 'SubstreamPartitionRouter', parent_stream_configs: [{
        type: 'ParentStreamConfig', stream: { $ref: '#/streams/0' }, parent_key: 'id', partition_field: 'parent_id',
      }] },
    }));
    const source = new DeclarativeManifestSource({
      spec: { type: 'Spec', connection_specification: { type: 'object' } },
      check: { type: 'CheckStream', stream_names: ['first'] }, streams: [parent, ...children],
    }, { client });
    const discovered = await source.discover({});
    const catalog = { streams: discovered.streams.filter((entry) => entry.name !== 'parents')
      .map((entry) => ({ stream: entry, sync_mode: 'full_refresh', destination_sync_mode: 'append' })) };
    const read = async () => {
      const records = [];
      for await (const message of await source.read({}, catalog)) {
        if (message.type === 'RECORD') records.push(message.record.data.id);
      }
      return records.sort();
    };
    assert.deepEqual(await read(), ['/first/one', '/first/two', '/second/one', '/second/two']);
    assert.equal(parentCalls, setting === false ? 2 : 1);
    assert.equal(childCalls.length, 4);
    if (setting === undefined) {
      assert.deepEqual(await read(), ['/first/one', '/first/two', '/second/one', '/second/two']);
      assert.equal(parentCalls, 2);
    }
  });
}

test('keeps different parent definitions with the same name independent', async () => {
  const calls = [];
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    const path = new URL(url).pathname;
    calls.push(path);
    return Response.json({ rows: path === '/parents'
      ? [{ id: 'one', kind: 'keep' }, { id: 'two', kind: 'skip' }]
      : [{ id: path }] });
  } });
  const schema_loader = { type: 'InlineSchemaLoader', schema: { type: 'object' } };
  const selector = (condition) => ({ type: 'RecordSelector',
    extractor: { type: 'DpathExtractor', field_path: ['rows'] },
    ...(condition === undefined ? {} : { record_filter: { type: 'RecordFilter', condition } }) });
  const parentRetriever = (condition) => ({ type: 'SimpleRetriever',
    requester: { type: 'HttpRequester', url: 'https://example.com/parents' }, record_selector: selector(condition) });
  const parent = { type: 'DeclarativeStream', name: 'parents', schema_loader, retriever: parentRetriever() };
  const children = ['keep', 'skip'].map((kind) => ({ type: 'DeclarativeStream', name: kind, schema_loader,
    retriever: { type: 'SimpleRetriever',
      requester: { type: 'HttpRequester', url: `https://example.com/${kind}/{{ stream_slice.parent_id }}` },
      record_selector: selector(), partition_router: { type: 'SubstreamPartitionRouter', parent_stream_configs: [{
        type: 'ParentStreamConfig', stream: { $ref: '#/streams/0', retriever: parentRetriever(`{{ record.kind == '${kind}' }}`) },
        parent_key: 'id', partition_field: 'parent_id',
      }] },
    },
  }));
  const source = new DeclarativeManifestSource({ spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['keep'] }, streams: [parent, ...children] }, { client });
  const catalog = await source.discover({});
  for await (const _message of await source.read({}, { streams: catalog.streams.slice(1)
    .map((stream) => ({ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' })) })) {}
  assert.deepEqual(calls.filter((path) => path !== '/parents'), ['/keep/one', '/skip/two']);
});
