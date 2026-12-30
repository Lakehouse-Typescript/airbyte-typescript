import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';
import { renderJinjaValue } from '../../../dist/connectors/jinja.js';

test('resolves legacy slice aliases to the complete slice', () => {
  const slice = { id: 'parent', start_time: '2024-01-01' };
  const scope = { stream_slice: slice, stream_partition: { id: 'parent' } };
  assert.equal(renderJinjaValue('{{ stream_partition.start_time }}', scope), '2024-01-01');
  assert.equal(renderJinjaValue('{{ stream_interval.id }}', scope), 'parent');
});

test('exposes parent extra fields through the partition while keeping them out of serialized internals', async () => {
  const calls = [];
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    const parsed = new URL(url);
    calls.push(parsed);
    return Response.json({ rows: parsed.pathname === '/parents' ? [{ id: 'parent', fields: ['a', 'b'] }] : [] });
  } });
  const schema_loader = { type: 'InlineSchemaLoader', schema: { type: 'object' } };
  const record_selector = { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } };
  const source = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['parents'] },
    streams: [{ type: 'DeclarativeStream', name: 'parents', schema_loader,
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/parents' }, record_selector } },
    { type: 'DeclarativeStream', name: 'children', schema_loader,
      incremental_sync: { type: 'DatetimeBasedCursor', cursor_field: 'updated_at', datetime_format: '%Y-%m-%d',
        start_datetime: '2024-01-01', end_datetime: '2024-01-02', is_client_side_incremental: true },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/children',
        request_parameters: { fields: "{{ stream_slice._partition.extra_fields['fields'] }}",
          start: '{{ stream_partition.start_time }}', snapshot: '{{ stream_slice | string }}' } }, record_selector,
        partition_router: { type: 'SubstreamPartitionRouter', parent_stream_configs: [{ type: 'ParentStreamConfig',
          stream: { $ref: '#/streams/0' }, parent_key: 'id', partition_field: 'id', extra_fields: [['fields']] }] },
      } },
    ],
  }, { client });
  const catalog = await source.discover({});
  for await (const _message of await source.read({}, { streams: [{
    stream: catalog.streams[1], sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: ['updated_at'],
  }] })) {}
  assert.deepEqual(calls.map((url) => url.pathname), ['/parents', '/children']);
  const params = calls[1].searchParams;
  assert.deepEqual(params.getAll('fields'), ['a', 'b']);
  assert.equal(params.get('start'), '2024-01-01');
  const snapshot = JSON.parse(params.get('snapshot'));
  assert.equal(snapshot.id, 'parent');
  assert.deepEqual(snapshot.extra_fields.fields, ['a', 'b']);
  assert.equal(Object.hasOwn(snapshot, '_partition'), false);
});
