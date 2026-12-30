import assert from 'node:assert/strict';
import test from 'node:test';
import { ControlPlaneService } from '../../dist/control-plane/service.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';

const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' },
  supported_destination_sync_modes: ['append'] });
const actor = { spec, check: () => ({ status: 'SUCCEEDED' }), discover: () => ({ streams: [{ name: 'items',
  json_schema: { type: 'object', properties: { id: { type: 'integer' } } }, supported_sync_modes: ['full_refresh'] }] }) };
const code = (status) => (error) => error.statusCode === status;
const manifest = { spec: { type: 'Spec', connection_specification: { type: 'object' } },
  check: { type: 'CheckStream', stream_names: ['items'] }, streams: [{ type: 'DeclarativeStream', name: 'items',
    json_schema: { type: 'object' }, retriever: { type: 'SimpleRetriever',
      requester: { type: 'HttpRequester', url: 'https://example.com/items' },
      record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: [] } } } }] };

test('moves unconnected sources and preserves workspace-bound connector definitions', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm', connectorRegistryUrl: 'disabled',
    sourceConnectors: { fixture: actor }, destinationConnectors: { fixture: actor } });
  try {
    const first = store.getDefaultWorkspace().workspaceId;
    const second = (await service.createWorkspace({ name: 'Second' })).workspaceId;
    const source = await service.createSource({ name: 'Source', workspaceId: first, sourceType: 'fixture', configuration: {} });
    assert.equal((await service.patchSource(source.sourceId, { workspaceId: second })).workspaceId, second);
    const destination = await service.createDestination({ name: 'Destination', workspaceId: second,
      destinationType: 'fixture', configuration: {} });
    const connection = await service.createConnection({ sourceId: source.sourceId, destinationId: destination.destinationId,
      schedule: { scheduleType: 'manual' }, configurations: { streams: [{ name: 'items', syncMode: 'full_refresh_append' }] } });
    assert.ok(connection.connectionId);
    await assert.rejects(service.patchSource(source.sourceId, { workspaceId: first, name: 'Moved' }), code(409));
    await assert.rejects(service.replaceSource(source.sourceId, { workspaceId: first, name: 'Moved', configuration: {} }), code(409));
    assert.equal((await service.getSource(source.sourceId)).workspaceId, second);
    assert.equal((await service.getSource(source.sourceId)).name, 'Source');
    await assert.rejects(service.patchSource(source.sourceId, { workspaceId: 'missing' }), code(404));

    const definition = await service.createConnectorDefinition(first, 'source', { name: 'Image',
      dockerRepository: 'fixture/source', dockerImageTag: '1' });
    const defined = store.createSource({ name: 'Defined', sourceType: 'Image', workspaceId: first, configuration: {},
      connector: { kind: 'definition', definitionId: definition.id } });
    await assert.rejects(service.patchSource(defined.sourceId, { workspaceId: second }), code(409));
    assert.equal((await service.getSource(defined.sourceId)).workspaceId, first);
    const declarative = await service.createDeclarativeSourceDefinition(first, { name: 'Manifest', manifest });
    const declared = await service.createSource({ name: 'Declared', workspaceId: first,
      definitionId: declarative.id, configuration: {} });
    await assert.rejects(service.patchSource(declared.sourceId, { workspaceId: second }), code(409));
    await assert.rejects(service.deleteDeclarativeSourceDefinition(first, declarative.id), code(409));
    assert.equal((await service.getSource(declared.sourceId)).workspaceId, first);
  } finally { store.close(); }
});

test('validates and versions workspace connector definitions', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm', connectorRegistryUrl: 'disabled' });
  try {
    const workspace = store.getDefaultWorkspace().workspaceId;
    const image = (name) => ({ name, dockerRepository: 'fixture/source', dockerImageTag: '1' });
    const first = await service.createConnectorDefinition(workspace, 'source', image('First'));
    const second = await service.createConnectorDefinition(workspace, 'source', image('Second'));
    await assert.rejects(service.createConnectorDefinition(workspace, 'source', image('First')), code(409));
    await assert.rejects(service.updateConnectorDefinition(workspace, 'source', second.id, image('First')), code(409));
    await assert.rejects(service.getConnectorDefinition(workspace, 'destination', first.id), code(404));
    const definition = await service.createDeclarativeSourceDefinition(workspace, { name: 'Manifest', manifest, version: 2 });
    await assert.rejects(service.createDeclarativeSourceDefinition(workspace, { name: 'Manifest', manifest }), code(409));
    await assert.rejects(service.createDeclarativeSourceDefinition(workspace, { name: 'Bad', manifest: {} }), code(400));
    await assert.rejects(service.updateDeclarativeSourceDefinition(workspace, definition.id, { manifest: {}, version: -1 }), code(400));
    const updated = await service.updateDeclarativeSourceDefinition(workspace, definition.id, { manifest });
    assert.equal(updated.version, 3);
    assert.equal((await service.deleteDeclarativeSourceDefinition(workspace, definition.id)).id, definition.id);
    await assert.rejects(service.getDeclarativeSourceDefinition(workspace, definition.id), code(404));
  } finally { store.close(); }
});
