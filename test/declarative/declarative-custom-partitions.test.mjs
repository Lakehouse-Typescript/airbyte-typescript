import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../dist/connectors/declarative.js';
import { HttpClient } from '../../dist/connectors/http.js';

const list = (cursor_field, values) => ({ type: 'ListPartitionRouter', cursor_field, values });
const custom = (class_name) => ({ type: 'CustomPartitionRouter', class_name, $parameters: { prefix: '{{ config.prefix }}' } });

function source(router, classes, fetcher = async () => Response.json({ rows: [] })) {
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
      retriever: { type: 'SimpleRetriever', partition_router: router,
        requester: { type: 'HttpRequester', url: 'https://example.com/items', http_method: 'POST',
          request_parameters: { region: '{{ stream_partition.region }}' }, request_body_json: { filter: { enabled: true } } },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } } }],
  }, { customPartitionRouterClasses: new Map(Object.entries(classes)),
    client: new HttpClient({ maxRetries: 0, fetcher }) });
}

test('combines custom slices with list partitions and request data', async () => {
  const calls = [];
  class Router {
    constructor({ parameters }) { this.prefix = parameters.prefix; }
    *streamSlices({ configuration, parameters }) {
      assert.equal(configuration.prefix, parameters.prefix);
      yield { partition: { tenant: this.prefix + 'a' }, extraFields: { label: 'first' } };
      yield { partition: { tenant: this.prefix + 'b' }, extraFields: { label: 'second' } };
    }
    requestParams({ streamPartition }) { return { tenant: streamPartition.tenant }; }
    requestHeaders({ streamExtraFields }) { return { 'x-label': streamExtraFields.label }; }
    requestBodyJson({ streamPartition }) { return { filter: { tenant: streamPartition.tenant } }; }
  }
  const reader = source([custom('Router'), list('region', ['eu', 'us'])], { Router }, async (url, init) => {
    const query = new URL(url).searchParams;
    const call = [query.get('tenant'), query.get('region'), new Headers(init.headers).get('x-label'), JSON.parse(init.body)];
    calls.push(call);
    return Response.json({ rows: [{ tenant: call[0], region: call[1] }] });
  });
  const config = { prefix: 'tenant-' };
  const catalog = await reader.discover(config);
  const records = [];
  for await (const message of await reader.read(config, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') records.push(message.record.data);
  }
  assert.deepEqual(calls, [
    ['tenant-a', 'eu', 'first', { filter: { enabled: true, tenant: 'tenant-a' } }],
    ['tenant-a', 'us', 'first', { filter: { enabled: true, tenant: 'tenant-a' } }],
    ['tenant-b', 'eu', 'second', { filter: { enabled: true, tenant: 'tenant-b' } }],
    ['tenant-b', 'us', 'second', { filter: { enabled: true, tenant: 'tenant-b' } }],
  ]);
  assert.deepEqual(records, calls.map(([tenant, region]) => ({ tenant, region })));
});

test('validates custom and grouped partition definitions', async () => {
  class MissingSlices {}
  class ConflictingBody {
    *streamSlices() { yield { partition: {} }; }
    requestBodyData() { return {}; }
    requestBodyJson() { return {}; }
  }
  const grouped = (underlying_partition_router, extra = {}) => ({ type: 'GroupingPartitionRouter', group_size: 2,
    underlying_partition_router, ...extra });
  const union = (partition_routers) => ({ type: 'UnionPartitionRouter', partition_field: 'id', partition_routers });
  const option = { type: 'RequestOption', inject_into: 'request_parameter', field_name: 'tenant' };
  for (const [router, classes, error] of [
    [custom('Unknown'), {}, /not loaded/u],
    [custom('MissingSlices'), { MissingSlices }, /must implement streamSlices/u],
    [custom('ConflictingBody'), { ConflictingBody }, /cannot implement both/u],
    [[list('id', ['a']), list('id', ['b'])], {}, /distinct cursor_field/u],
    [[grouped(list('id', ['a'])), grouped(list('id', ['b']))], {}, /one GroupingPartitionRouter/u],
    [[grouped(list('id', ['a'])), custom('Unknown')], {}, /combined with ListPartitionRouter/u],
    [grouped(list('id', ['a']), { deduplicate: 'yes' }), {}, /deduplicate must be a boolean/u],
    [grouped(undefined), {}, /needs an underlying_partition_router/u],
    [union([list('id', ['a'])]), {}, /at least two/u],
    [union([list('id', ['a']), null]), {}, /child routers must be configured/u],
    [union([{ ...list('id', ['a']), request_option: option }, list('id', ['b'])]), {}, /use stream_partition values directly/u],
    [grouped({ ...list('id', ['a']), request_option: option }), {}, /use stream_partition values directly/u],
    [[union([list('id', ['a']), list('id', ['b'])]), custom('Unknown')], {}, /combined with ListPartitionRouter/u],
    [[union([list('id', ['a']), list('id', ['b'])]), list('id', ['c'])], {}, /distinct cursor_field/u],
    [{ type: 'SubstreamPartitionRouter', parent_stream_configs: [] }, {}, /at least one parent_stream_config/u],
    [{ type: 'UnknownPartitionRouter' }, {}, /not supported/u],
  ]) await assert.rejects(async () => source(router, classes).discover({ prefix: 'x' }), error, JSON.stringify(router));
});

test('rejects grouped partitions that overlap an outer field', async () => {
  const reader = source([{ type: 'GroupingPartitionRouter', group_size: 2,
    underlying_partition_router: list('id', ['a']) }, list('id', ['b'])], {});
  const catalog = await reader.discover({});
  await assert.rejects(async () => {
    for await (const _ of await reader.read({}, { streams: [{ stream: catalog.streams[0],
      sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {}
  }, /grouped and outer partition fields must be distinct/u);
});

test('merges custom partition metadata and runs lifecycle callbacks in order', async () => {
  const events = [];
  class First {
    *streamSlices() {
      yield { partition: { region: 'eu', parent_slice: {} }, extraFields: { first: 1 },
        cursorSlice: { start: 'a' }, dependencyState: { first: 1 },
        afterCheck() { events.push('check first'); }, afterSlice() { events.push('slice first'); } };
    }
  }
  class Second {
    *streamSlices() {
      yield { partition: { tenant: 'one', parent_slice: { project: 'p' } }, extraFields: { second: 2 },
        cursorSlice: { end: 'b' }, dependencyState: { second: 2 },
        afterCheck() { events.push('check second'); }, afterSlice() { events.push('slice second'); } };
    }
    requestHeaders({ streamExtraFields, cursorSlice, streamPartition }) {
      assert.deepEqual(streamPartition.parent_slice, { project: 'p' });
      assert.deepEqual(streamExtraFields, { first: 1, second: 2 });
      assert.deepEqual(cursorSlice, { start: 'a', end: 'b' });
      return { 'x-tenant': streamPartition.tenant };
    }
  }
  const reader = source([custom('First'), custom('Second')], { First, Second }, async (url, init) => {
    assert.equal(new URL(url).searchParams.get('region'), 'eu');
    assert.equal(new Headers(init.headers).get('x-tenant'), 'one');
    return Response.json({ rows: [{ id: 1 }] });
  });
  assert.equal((await reader.check({ prefix: 'x' })).status, 'SUCCEEDED');
  assert.deepEqual(events, ['check first', 'check second']);
  const catalog = await reader.discover({ prefix: 'x' });
  const rows = [];
  for await (const message of await reader.read({ prefix: 'x' }, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') rows.push(message.record.data);
  }
  assert.deepEqual(rows, [{ id: 1 }]);
  assert.deepEqual(events, ['check first', 'check second', 'slice first', 'slice second']);
});

test('accepts equivalent parent slices and rejects conflicting custom partitions', async () => {
  for (const [secondPartition, valid] of [
    [{ other: 'b', parent_slice: { nested: { id: 1 }, project: 'p' } }, true],
    [{ other: 'b', parent_slice: {} }, true],
    [{ other: 'b', parent_slice: { project: 'different' } }, false],
    [{ region: 'eu' }, false],
  ]) {
    class First { *streamSlices() { yield { partition: { region: 'eu', parent_slice: { project: 'p', nested: { id: 1 } } } }; } }
    class Second { *streamSlices() { yield { partition: secondPartition }; } }
    const reader = source([custom('First'), custom('Second')], { First, Second });
    const catalog = await reader.discover({ prefix: 'x' });
    const consume = async () => {
      for await (const _ of await reader.read({ prefix: 'x' }, { streams: [{ stream: catalog.streams[0],
        sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {}
    };
    if (valid) await consume();
    else await assert.rejects(consume(), /duplicate field/u);
  }
});
