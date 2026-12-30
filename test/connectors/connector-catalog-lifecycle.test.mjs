import assert from 'node:assert/strict';
import test from 'node:test';
import { AirbyteConnectorRegistry, ConnectorRegistryError, connectorTypeName } from '../../dist/connectors/registry.js';
import { ControlPlaneError, ControlPlaneService } from '../../dist/control-plane/service.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';

const specification = { protocol_version: '0.19.0', connectionSpecification: { type: 'object',
  properties: { token: { type: 'string', airbyte_secret: true } } } };
const raw = (role, name) => ({ [role + 'DefinitionId']: role + '-id', name: 'Example ' + role,
  dockerRepository: 'airbyte/' + role + '-' + name, dockerImageTag: '1.0.0', spec: specification,
  documentationUrl: 'https://docs.example/' + name, tags: ['Cloud'], supportLevel: 'community',
  releaseStage: 'beta', supportsFileTransfer: true, connectorIPCOptions: {
    dataChannel: { supportedSerialization: ['jsonl', 2], supportedTransport: ['stdio'] },
  } });
const registryBody = () => ({ sources: [raw('source', 'example'), { tombstone: true }, null],
  destinations: [raw('destination', 'example')] });
const code = (expected) => (error) => error instanceof ControlPlaneError && error.statusCode === expected;

test('catalog parses, caches, filters and supplies source and destination definitions', async () => {
  let calls = 0;
  const registry = new AirbyteConnectorRegistry({ url: 'https://registry.example/catalog?token=secret',
    fetcher: async (_url, options) => {
      calls++;
      assert.equal(options.redirect, 'error');
      return Response.json(registryBody());
    } });
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm', connectorRegistry: registry });
  try {
    const page = await service.listConnectorCatalog('source', 'cloud', 10, 0);
    assert.equal(page.total, 1);
    assert.equal(page.data[0].connectorType, 'example');
    assert.deepEqual(page.data[0].connectorIPCOptions.dataChannel.supportedSerialization, ['jsonl']);
    assert.equal(connectorTypeName(page.data[0]), 'example');
    const entry = await service.getConnectorCatalogEntry('source-id');
    assert.deepEqual(entry.specification, specification);
    assert.equal((await registry.getByDockerRepository(' AIRBYTE/source-example ', 'source')).definitionId, 'source-id');
    assert.equal((await registry.getByName('Example destination', 'destination')).definitionId, 'destination-id');
    assert.equal(await registry.getByName('missing', 'source'), undefined);
    assert.equal(calls, 1);
    const source = await service.createSource({ name: 'Source', definitionId: 'source-id', configuration: { token: 'secret' } });
    const destination = await service.createDestination({ name: 'Destination', definitionId: 'destination-id',
      configuration: { token: 'secret' } });
    assert.equal(source.sourceType, 'example');
    assert.equal(destination.destinationType, 'example');
    assert.equal(source.configuration.token, '**********');
    assert.equal(destination.configuration.token, '**********');
    await assert.rejects(service.getConnectorCatalogEntry('missing'), code(404));
    await assert.rejects(service.createSource({ name: 'Invalid', definitionId: 'destination-id', configuration: {} }), code(404));
    registry.invalidate();
    await registry.list();
    assert.equal(calls, 2);
    await service.deleteSource(source.sourceId);
    await service.deleteDestination(destination.destinationId);
  } finally { store.close(); }
});

test('registry bounds responses and retains a cached catalog when refresh fails', async () => {
  for (const response of [
    new Response('not json'),
    Response.json({ sources: [], destinations: 'invalid' }),
    Response.json({ sources: [{ name: 'unusable' }], destinations: [] }),
    new Response('private', { status: 503 }),
    new Response('x'.repeat(100), { headers: { 'content-length': '100' } }),
    new Response(new ReadableStream({ start(controller) {
      controller.enqueue(new Uint8Array(80)); controller.close();
    } })),
  ]) {
    const registry = new AirbyteConnectorRegistry({ url: 'https://registry.example/catalog?token=secret',
      maxResponseBytes: 50, fetcher: async () => response });
    await assert.rejects(registry.list(), (error) => error instanceof ConnectorRegistryError && !error.message.includes('secret'));
  }
  let calls = 0;
  const registry = new AirbyteConnectorRegistry({ url: 'https://registry.example/catalog', cacheTtlMs: 1,
    fetcher: async () => ++calls === 1 ? Response.json(registryBody()) : new Response('', { status: 503 }) });
  assert.equal((await registry.list()).length, 2);
  await new Promise((resolve) => setTimeout(resolve, 5));
  assert.equal((await registry.list()).length, 2);
  assert.equal(calls, 2);
  assert.throws(() => new AirbyteConnectorRegistry({ cacheTtlMs: 0 }), TypeError);
  assert.throws(() => new AirbyteConnectorRegistry({ maxResponseBytes: 0 }), TypeError);
  assert.deepEqual(await new AirbyteConnectorRegistry({ url: '0' }).list(), []);
});

test('workspace connector definitions support updates and protect definitions in use', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm', connectorRegistryUrl: '0' });
  const workspaceId = store.getDefaultWorkspace().workspaceId;
  try {
    const input = { name: 'Custom', dockerRepository: 'example/source-custom', dockerImageTag: '1',
      documentationUrl: 'https://docs.example/' };
    const definition = await service.createConnectorDefinition(workspaceId, 'source', input);
    assert.equal((await service.getConnectorDefinition(workspaceId, 'source', definition.id)).name, 'Custom');
    assert.equal((await service.listConnectorDefinitions(workspaceId, 'source', 10, 0)).total, 1);
    await assert.rejects(service.createConnectorDefinition(workspaceId, 'source', input), code(409));
    await assert.rejects(service.createConnectorDefinition(workspaceId, 'source', { ...input, documentationUrl: 'file:///tmp/x' }), code(400));
    const updated = await service.updateConnectorDefinition(workspaceId, 'source', definition.id,
      { name: 'Updated', dockerImageTag: '2' });
    assert.equal(updated.dockerRepository, input.dockerRepository);
    assert.equal(updated.dockerImageTag, '2');
    const source = store.createSource({ name: 'Using definition', sourceType: 'Updated', workspaceId,
      configuration: {}, connector: { kind: 'definition', definitionId: definition.id } });
    await assert.rejects(service.deleteConnectorDefinition(workspaceId, 'source', definition.id), code(409));
    await service.deleteSource(source.sourceId);
    await assert.rejects(service.deleteConnectorDefinition(workspaceId, 'source', definition.id), code(409));
    const unused = await service.createConnectorDefinition(workspaceId, 'source', { ...input, name: 'Unused' });
    assert.equal((await service.deleteConnectorDefinition(workspaceId, 'source', unused.id)).id, unused.id);
    await assert.rejects(service.getConnectorDefinition(workspaceId, 'source', unused.id), code(404));
  } finally { store.close(); }
});

test('declarative definitions round-trip YAML, version changes and in-use protection', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm', connectorRegistryUrl: '0' });
  const workspaceId = store.getDefaultWorkspace().workspaceId;
  const manifest = { type: 'DeclarativeSource', spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] }, streams: [{ type: 'DeclarativeStream', name: 'items',
      json_schema: { type: 'object' }, retriever: { type: 'SimpleRetriever',
        requester: { type: 'HttpRequester', url: 'https://example.com/items' },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } } }] };
  try {
    const { yaml } = await service.formatDeclarativeSourceYaml(workspaceId, { manifest });
    assert.deepEqual(await service.parseDeclarativeSourceYaml(workspaceId, { yaml }), manifest);
    await assert.rejects(service.parseDeclarativeSourceYaml(workspaceId, { yaml: 'streams: [broken' }), code(400));
    await assert.rejects(service.formatDeclarativeSourceYaml(workspaceId, { manifest: { type: 'Invalid' } }), code(400));
    const definition = await service.createDeclarativeSourceDefinition(workspaceId, { name: 'Declarative', manifest, version: 3 });
    await assert.rejects(service.createDeclarativeSourceDefinition(workspaceId, { name: 'Declarative', manifest }), code(409));
    assert.equal((await service.listDeclarativeSourceDefinitions(workspaceId, 10, 0)).total, 1);
    const updated = await service.updateDeclarativeSourceDefinition(workspaceId, definition.id, { manifest });
    assert.equal(updated.version, 4);
    await assert.rejects(service.updateDeclarativeSourceDefinition(workspaceId, definition.id, { manifest, version: -1 }), code(400));
    const source = await service.createSource({ name: 'Declarative source', definitionId: definition.id, configuration: {} });
    assert.equal(source.definitionId, definition.id);
    await assert.rejects(service.deleteDeclarativeSourceDefinition(workspaceId, definition.id), code(409));
    await service.deleteSource(source.sourceId);
    await assert.rejects(service.deleteDeclarativeSourceDefinition(workspaceId, definition.id), code(409));
    const unused = await service.createDeclarativeSourceDefinition(workspaceId, { name: 'Unused', manifest });
    assert.equal((await service.deleteDeclarativeSourceDefinition(workspaceId, unused.id)).id, unused.id);
  } finally { store.close(); }
});
