import assert from 'node:assert/strict';
import test from 'node:test';
import { ControlPlaneService } from '../../dist/control-plane/service.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';
import { listBuiltinConnectors } from '../../dist/runtime/load-connector.js';

test('every built-in connector exposes its specification through the control plane', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm', connectorRegistryUrl: '0' });
  const workspaceId = store.getDefaultWorkspace().workspaceId;
  try {
    for (const role of ['source', 'destination']) {
      for (const name of listBuiltinConnectors(role)) {
        const connector = { kind: 'builtin', id: name };
        const actor = role === 'source'
          ? await service.createSource({ name, sourceType: name, workspaceId, connector, configuration: {} })
          : await service.createDestination({ name, destinationType: name, workspaceId, connector, configuration: {} });
        const specification = role === 'source'
          ? await service.getSourceSpecification(actor.sourceId)
          : await service.getDestinationSpecification(actor.destinationId);
        assert.equal(specification.connectionSpecification.type, 'object', role + ' ' + name);
      }
    }
  } finally { store.close(); }
});
