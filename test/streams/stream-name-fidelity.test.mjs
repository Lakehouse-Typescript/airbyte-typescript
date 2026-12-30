import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../dist/connectors/declarative.js';
import { HttpApiSource, HttpClient, HttpStream } from '../../dist/connectors/http.js';
import { buildConnectionConfiguration, normalizeConnectionConfigurations } from '../../dist/control-plane/stream-config.js';
import { assertAirbyteMessage, assertConfiguredAirbyteCatalog } from '../../dist/protocol/messages.js';

const descriptors = [
  { name: '' },
  { name: '', namespace: '' },
  { name: '', namespace: 'group' },
  { name: '  ' },
  { name: 'é', namespace: '☃' },
];
const spec = { connectionSpecification: { type: 'object' }, supported_destination_sync_modes: ['append'] };

function streamDescriptor(stream) {
  return { name: stream.name, ...(stream.namespace === undefined ? {} : { namespace: stream.namespace }) };
}

async function read(source, catalog, state) {
  const messages = [];
  for await (const message of await source.read({}, catalog, state)) {
    assertAirbyteMessage(message);
    messages.push(message);
  }
  return messages;
}

test('HTTP stream names retain their exact values through configuration and state', async () => {
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => Response.json({
    rows: [{ id: Number(new URL(url).pathname.slice(1)) }],
  }) });
  const streams = descriptors.map((descriptor, index) => new HttpStream({
    ...descriptor, jsonSchema: { type: 'object' }, url: () => `https://example.com/${index}`, recordsPath: ['rows'],
    cursorField: ['id'], sourceDefinedCursor: true,
  }));
  const source = new HttpApiSource({ specification: spec, streams, client });
  const discovered = await source.discover({});
  assertAirbyteMessage({ type: 'CATALOG', catalog: discovered });
  assert.deepEqual(discovered.streams.map(streamDescriptor), descriptors);
  const configurations = { streams: descriptors.map((descriptor) => ({ ...descriptor, namespace: descriptor.namespace ?? null,
    syncMode: 'incremental', destinationSyncMode: 'append' })) };
  assert.deepEqual(normalizeConnectionConfigurations(configurations).streams.map((entry) => entry.name), descriptors.map((entry) => entry.name));
  const { catalog } = buildConnectionConfiguration(configurations, discovered, spec);
  assertConfiguredAirbyteCatalog(catalog);
  const initialState = descriptors.map((descriptor, index) => ({ type: 'STREAM', stream: {
    stream_descriptor: descriptor, stream_state: { id: index },
  } }));
  const messages = await read(source, catalog, initialState);
  assert.deepEqual(messages.filter((message) => message.type === 'RECORD').map((message) => [
    message.record.stream, message.record.namespace ?? null, message.record.data.id,
  ]), descriptors.map((descriptor, index) => [descriptor.name, descriptor.namespace ?? null, index]));
  assert.deepEqual(messages.filter((message) => message.type === 'STATE').map((message) => [
    streamDescriptor(message.state.stream.stream_descriptor), message.state.stream.stream_state.id,
  ]), descriptors.map((descriptor, index) => [descriptor, index]));
});

test('declarative streams preserve empty and whitespace names during checks and reads', async () => {
  const calls = [];
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    const path = new URL(url).pathname;
    calls.push(path);
    return Response.json({ rows: [{ path }] });
  } });
  const streams = descriptors.map((descriptor, index) => ({ type: 'DeclarativeStream', ...descriptor,
    schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object' } },
    retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: `https://example.com/${index}` },
      record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } },
  }));
  const source = new DeclarativeManifestSource({ spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['', '  '] }, streams }, { client });
  const discovered = await source.discover({});
  assert.deepEqual(discovered.streams.map(streamDescriptor), descriptors);
  assert.deepEqual(await source.check({}), { status: 'SUCCEEDED' });
  assert.deepEqual(calls.splice(0), ['/0', '/1', '/2', '/3']);
  const messages = await read(source, { streams: discovered.streams.map((stream) => ({
    stream, sync_mode: 'full_refresh', destination_sync_mode: 'append',
  })) });
  assert.deepEqual(messages.filter((message) => message.type === 'RECORD').map((message) => [
    message.record.stream, message.record.namespace ?? null, message.record.data.path,
  ]), descriptors.map((descriptor, index) => [descriptor.name, descriptor.namespace ?? null, '/' + index]));
});

for (const dynamic of [false, true]) {
  test(`${dynamic ? 'dynamic' : 'static'} state-delegating streams retain empty names`, async () => {
    const calls = [];
    const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
      const path = new URL(url).pathname;
      calls.push(path);
      return Response.json({ rows: [{ seq: 2 }] });
    } });
    const branch = (path) => ({ type: 'DeclarativeStream', name: '',
      schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object' } },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: `https://example.com/${path}` },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } },
    });
    const stream = { type: 'StateDelegatingStream', name: '', full_refresh_stream: branch('full'),
      incremental_stream: { ...branch('incremental'), incremental_sync: {
        type: 'IncrementingCountCursor', cursor_field: 'seq', start_value: 0,
      } } };
    const manifest = { spec: { type: 'Spec', connection_specification: { type: 'object' } },
      check: { type: 'CheckStream', stream_names: [''] }, streams: dynamic ? [] : [stream] };
    if (dynamic) {
      manifest.dynamic_streams = [{ type: 'DynamicDeclarativeStream', stream_template: stream,
        components_resolver: { type: 'ParametrizedComponentsResolver', stream_parameters: {
          type: 'StreamParametersDefinition', list_of_parameters_for_stream: [{ name: '' }],
        }, components_mapping: [['name'], ['full_refresh_stream', 'name'], ['incremental_stream', 'name']]
          .map((field_path) => ({ type: 'ComponentMappingDefinition', field_path,
            value: '{{ components_values.name }}' })) } }];
    }
    const source = new DeclarativeManifestSource(manifest, { client });
    const discovered = await source.discover({});
    assert.equal(discovered.streams[0].name, '');
    const catalog = { streams: [{ stream: discovered.streams[0], sync_mode: 'incremental',
      destination_sync_mode: 'append', cursor_field: ['seq'] }] };
    const initial = await read(source, catalog);
    assert.ok(initial.some((message) => message.type === 'RECORD' && message.record.stream === ''));
    const saved = [{ type: 'STREAM', stream: { stream_descriptor: { name: '' }, stream_state: { seq: 1 } } }];
    const resumed = await read(source, catalog, saved);
    assert.ok(resumed.some((message) => message.type === 'STATE' && message.state.stream.stream_descriptor.name === ''));
    assert.deepEqual(calls, ['/full', '/incremental']);
  });
}

test('dynamic stream names remain strings when they resemble YAML values', async () => {
  const names = ['', '  ', 'true', '12', 'null', '"quoted"'];
  const stream = { type: 'DeclarativeStream', name: 'template',
    schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object' } },
    retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/rows' },
      record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } },
  };
  const source = new DeclarativeManifestSource({ spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: [''] }, streams: [], dynamic_streams: [{ type: 'DynamicDeclarativeStream',
      stream_template: stream, components_resolver: { type: 'ParametrizedComponentsResolver', stream_parameters: {
        type: 'StreamParametersDefinition', list_of_parameters_for_stream: names.map((name) => ({ name })),
      }, components_mapping: [{ type: 'ComponentMappingDefinition', field_path: ['name'], value: '{{ components_values.name }}' }] },
    }] }, { client: new HttpClient({ maxRetries: 0, fetcher: async () => Response.json({ rows: [{}] }) }) });
  const discovered = await source.discover({});
  assert.deepEqual(discovered.streams.map((entry) => entry.name), names);
  const messages = await read(source, { streams: discovered.streams.map((entry) => ({
    stream: entry, sync_mode: 'full_refresh', destination_sync_mode: 'append',
  })) });
  assert.deepEqual(messages.filter((message) => message.type === 'RECORD').map((message) => message.record.stream), names);
});

test('stream names still require strings', () => {
  assert.throws(() => new HttpStream({ name: null, jsonSchema: {}, url: () => 'https://example.com' }), TypeError);
  assert.throws(() => normalizeConnectionConfigurations({ streams: [{ name: 1 }] }), /name must be a string/u);
});
