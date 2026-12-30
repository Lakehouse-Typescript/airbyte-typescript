import assert from 'node:assert/strict';
import test from 'node:test';
import { ControlPlaneService } from '../../dist/control-plane/service.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';

const actor = { spec: () => ({ protocol_version: '0.19.0', connectionSpecification: {
  type: 'object', properties: { token: { type: 'string', airbyte_secret: true }, region: { type: 'string' } },
} }), check: () => ({ status: 'SUCCEEDED' }) };

for (const role of ['source', 'destination']) {
  test(`${role} updates apply workspace OAuth credentials and preserve masked values`, async () => {
    const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
    const workspaceId = store.getDefaultWorkspace().workspaceId;
    const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm', connectorRegistryUrl: 'disabled',
      sourceConnectors: { fixture: actor }, destinationConnectors: { fixture: actor } });
    try {
      const title = role === 'source' ? 'Source' : 'Destination';
      const create = role === 'source' ? store.createSource.bind(store) : store.createDestination.bind(store);
      const resource = create({ name: title, workspaceId, [role + 'Type']: 'fixture',
        configuration: { token: 'original', region: 'us' }, connector: { kind: 'registered', name: 'fixture' } });
      const id = resource[role + 'Id'];
      const secret = (token) => store.createSecret(workspaceId, JSON.stringify({
        [role + 'Type']: 'fixture', configuration: { token },
      }));
      const first = secret('first');
      const patched = await service['patch' + title](id, { configuration: { token: '**********', region: 'eu' }, secretId: first });
      assert.deepEqual(patched.configuration, { token: '**********', region: 'eu' });
      assert.deepEqual((await service['get' + title](id)).configuration, { token: 'first', region: 'eu' });
      const second = secret('second');
      await service['replace' + title](id, { name: 'Replaced', configuration: { token: '**********' }, secretId: second });
      assert.deepEqual((await service['get' + title](id)).configuration, { token: 'second' });
      const invalid = store.createSecret(workspaceId, JSON.stringify({ [role + 'Type']: 'other', configuration: { token: 'bad' } }));
      await assert.rejects(service['patch' + title](id, { secretId: invalid }), /different .* type/u);
      assert.deepEqual((await service['get' + title](id)).configuration, { token: 'second' });
    } finally { store.close(); }
  });
}
