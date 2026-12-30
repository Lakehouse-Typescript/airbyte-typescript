import assert from 'node:assert/strict';
import test from 'node:test';
import { ControlPlaneError, ControlPlaneService } from '../../dist/control-plane/service.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';

test('connection policies accept both API names and validate namespace settings', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  const connector = {
    spec: () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' } }),
    check: () => ({ status: 'SUCCEEDED' }), discover: () => ({ streams: [] }),
  };
  const service = new ControlPlaneService(store, {
    dataDirectory: '/dev/shm', connectorRegistryUrl: 'disabled',
    sourceConnectors: { fixture: connector }, destinationConnectors: { fixture: connector },
  });
  const workspaceId = store.getDefaultWorkspace().workspaceId;
  const badRequest = (error) => error instanceof ControlPlaneError && error.statusCode === 400;
  try {
    const source = await service.createSource({ workspaceId, name: 'Source', sourceType: 'fixture', configuration: {} });
    const destination = await service.createDestination({ workspaceId, name: 'Destination', destinationType: 'fixture', configuration: {} });
    const connection = await service.createConnection({ sourceId: source.sourceId, destinationId: destination.destinationId,
      catalog: { streams: [] }, nonBreakingSchemaUpdatesBehavior: 'ignore',
      namespaceDefinition: 'custom_format', namespaceFormat: '${SOURCE_NAMESPACE}_archive', prefix: 'copy_' });
    assert.equal(connection.schemaChangePolicy, 'approve_changes');
    assert.equal(connection.namespaceFormat, '${SOURCE_NAMESPACE}_archive');
    for (const [behavior, policy] of [['disable_connection', 'stop_on_change'],
      ['propagate_columns', 'propagate_fields'], ['propagate_fully', 'propagate_all'], ['ignore', 'approve_changes']]) {
      const updated = await service.updateConnection(connection.connectionId, {
        nonBreakingSchemaUpdatesBehavior: behavior, schemaChangePolicy: policy,
      });
      assert.equal(updated.schemaChangePolicy, policy);
      assert.equal(updated.nonBreakingSchemaUpdatesBehavior, behavior);
    }
    for (const update of [
      { nonBreakingSchemaUpdatesBehavior: 'unknown' },
      { schemaChangePolicy: 'propagate_all', nonBreakingSchemaUpdatesBehavior: 'ignore' },
      { schemaChangePolicy: 'unknown' }, { namespaceDefinition: 'unknown' },
      { namespaceFormat: 42 }, { namespaceFormat: '${UNKNOWN}' }, { prefix: 42 },
    ]) await assert.rejects(service.updateConnection(connection.connectionId, update), badRequest);
    const cleared = await service.updateConnection(connection.connectionId, { namespaceFormat: null });
    assert.equal(cleared.namespaceFormat, undefined);
    assert.equal(cleared.prefix, 'copy_');
  } finally {
    store.close();
  }
});
