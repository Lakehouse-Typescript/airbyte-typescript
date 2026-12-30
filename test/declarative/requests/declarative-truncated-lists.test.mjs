import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

const selector = { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } };
const nested = { type: 'SimpleRetriever', requester: { type: 'HttpRequester',
  url: 'https://example.com/parents/{{ stream_slice.parent_record.id }}/children' }, record_selector: selector };
const parents = [
  { id: 'a', children: { has_more: true, total_count: 3, data: [{ id: 0 }] } },
  { id: 'b', children: { has_more: true, total_count: 1, data: [{ id: 4 }] } },
  { id: 'c', children: { has_more: false, data: [{ id: 5 }] } },
];

function source(retriever, fetcher, options = {}) {
  const expander = { type: 'RecordExpander', expand_records_from_field: ['children', 'data'],
    truncation_indicator_path: ['children', 'has_more'], truncated_list_retriever: retriever,
    parent_fields: [{ type: 'ParentFieldPath', parent_path: ['id'], record_path: ['parent_id'] }] };
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'],
          record_expander: expander } } } }],
  }, { client: new HttpClient({ maxRetries: 0, fetcher }), ...options });
}

async function read(reader) {
  const catalog = await reader.discover({});
  const records = [];
  for await (const message of await reader.read({}, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') records.push(message.record.data);
  }
  return records;
}

test('fetches truncated lists and falls back to embedded items when empty', async (t) => {
  const warnings = [];
  t.mock.method(console, 'warn', (message) => warnings.push(message));
  const paths = [];
  const reader = source(nested, async (input) => {
    const path = new URL(input).pathname;
    paths.push(path);
    if (path === '/items') return Response.json({ rows: parents });
    if (path === '/parents/a/children') return Response.json({ rows: [{ id: 1 }, { id: 2 }] });
    if (path === '/parents/b/children') return Response.json({ rows: [] });
    assert.fail('Unexpected path ' + path);
  });
  assert.deepEqual(await read(reader), [
    { id: 1, parent_id: 'a' }, { id: 2, parent_id: 'a' }, { id: 4, parent_id: 'b' }, { id: 5, parent_id: 'c' },
  ]);
  assert.deepEqual(paths, ['/items', '/parents/a/children', '/parents/b/children']);
  assert.equal(warnings.length, 1);
  assert.match(warnings[0], /2 item.*3 total/u);
});

test('custom truncated-list retrievers receive the parent and inherited parameters', async (t) => {
  t.mock.method(console, 'warn', () => {});
  class Custom {
    constructor({ streamName, parameters }) { assert.match(streamName, /RecordExpander/u); this.prefix = parameters.prefix; }
    async *readRecords({ streamSlice }) { yield { id: this.prefix + streamSlice.parent_record.id }; }
  }
  const reader = source({ type: 'CustomRetriever', class_name: 'Custom', $parameters: { prefix: 'child-' } },
    async () => Response.json({ rows: parents }), { customRetrieverClasses: new Map([['Custom', Custom]]) });
  assert.deepEqual((await read(reader)).map((row) => row.id), ['child-a', 'child-b', 5]);
});

test('truncated-list retrievers validate their supported components', async () => {
  const never = async () => assert.fail('Invalid retrievers must not send requests');
  for (const [retriever, expected] of [
    [{ type: 'Other' }, /must be SimpleRetriever or CustomRetriever/u],
    [{ ...nested, partition_router: {} }, /does not support partition_router/u],
    [{ ...nested, pagination_reset: {} }, /does not support pagination_reset/u],
    [{ type: 'CustomRetriever', class_name: 'Missing' }, /not loaded/u],
    [{ type: 'CustomRetriever', class_name: 'Invalid' }, /must implement readRecords/u],
  ]) {
    await assert.rejects(read(source(retriever, never, { customRetrieverClasses: new Map([['Invalid', class {}]]) })), expected);
  }
});
