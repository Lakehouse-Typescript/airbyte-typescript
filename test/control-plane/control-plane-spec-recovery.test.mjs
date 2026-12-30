import assert from 'node:assert/strict';
import test from 'node:test';
import { ControlPlaneService } from '../../dist/control-plane/service.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';

for (const role of ['source', 'destination']) {
  test(`${role} masks configuration while its specification is unavailable and recovers`, async () => {
    const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
    const workspaceId = store.getDefaultWorkspace().workspaceId;
    let available = false;
    const actor = { spec() {
      if (!available) throw new Error('Specification unavailable');
      return { protocol_version: '0.19.0', connectionSpecification: { type: 'object', properties: {
        token: { type: 'string', airbyte_secret: true }, region: { type: 'string' },
      } } };
    } };
    const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm', connectorRegistryUrl: 'disabled',
      sourceConnectors: { fixture: actor }, destinationConnectors: { fixture: actor } });
    try {
      const title = role === 'source' ? 'Source' : 'Destination';
      const create = role === 'source' ? store.createSource.bind(store) : store.createDestination.bind(store);
      const resource = create({ name: title, workspaceId, [role + 'Type']: 'fixture',
        configuration: { token: 'private', region: 'us' }, connector: { kind: 'registered', name: 'fixture' } });
      const id = resource[role + 'Id'];
      const masked = await service['get' + title + 'ForApi'](id);
      assert.deepEqual(masked.configuration, { token: '**********', region: '**********' });
      const unavailable = (error) => error.statusCode === 503;
      await assert.rejects(service['patch' + title](id, { configuration: masked.configuration }), unavailable);
      await assert.rejects(service['replace' + title](id, { name: title, configuration: masked.configuration }), unavailable);
      await service['patch' + title](id, { configuration: { region: 'eu' } });
      assert.deepEqual((await service['get' + title](id)).configuration, { token: 'private', region: 'eu' });
      available = true;
      assert.deepEqual((await service['get' + title + 'ForApi'](id)).configuration, { token: '**********', region: 'eu' });
      await service['replace' + title](id, { name: title, configuration: { token: '**********', region: 'us' } });
      assert.deepEqual((await service['get' + title](id)).configuration, { token: 'private', region: 'us' });
    } finally { store.close(); }
  });
}
