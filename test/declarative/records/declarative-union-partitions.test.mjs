import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

const custom = (class_name) => ({ type: 'CustomPartitionRouter', class_name });
const union = { type: 'UnionPartitionRouter', partition_field: 'id',
  partition_routers: [custom('First'), custom('Second')] };
const outer = { type: 'ListPartitionRouter', cursor_field: 'region', values: ['eu', 'us'] };

function source(first, second, calls) {
  const router = (slices) => class { *streamSlices() { yield* slices; } };
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
      retriever: { type: 'SimpleRetriever', partition_router: [union, outer],
        requester: { type: 'HttpRequester', url: 'https://example.com/items', request_parameters: {
          id: '{{ stream_partition.id }}', region: '{{ stream_partition.region }}',
          shard: '{{ stream_slice.extra_fields.shard }}',
        } },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } },
      },
    }],
  }, { customPartitionRouterClasses: new Map([['First', router(first)], ['Second', router(second)]]),
    client: new HttpClient({ maxRetries: 0, fetcher: async (input) => {
      const query = new URL(input).searchParams;
      calls.push([query.get('id'), query.get('region'), query.get('shard')]);
      return Response.json({ rows: [{ ok: true }] });
    } }) });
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

test('union partitions retain extra fields and distinguish scalar types', async () => {
  const calls = [];
  const reader = source([
    { partition: { id: 1, shard: 'first' } },
    { partition: { id: '1', shard: 'string' } },
    { partition: { id: true, shard: 'boolean' } },
  ], [
    { partition: { id: 1, shard: 'duplicate' } },
    { partition: { id: 'other', shard: 'second' } },
  ], calls);
  assert.equal((await read(reader)).length, 8);
  assert.deepEqual(calls, [
    ['1', 'eu', 'first'], ['1', 'us', 'first'],
    ['1', 'eu', 'string'], ['1', 'us', 'string'],
    ['true', 'eu', 'boolean'], ['true', 'us', 'boolean'],
    ['other', 'eu', 'second'], ['other', 'us', 'second'],
  ]);
});

test('union partitions require a scalar key before requesting records', async () => {
  for (const partition of [{}, { id: null }, { id: {} }, { id: [] }]) {
    const calls = [];
    await assert.rejects(read(source([{ partition }], [], calls)), /union child partition must include scalar id/u);
    assert.deepEqual(calls, []);
  }
});
