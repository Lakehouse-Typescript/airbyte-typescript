import assert from 'node:assert/strict';
import test from 'node:test';
import { ControlPlaneService } from '../../dist/control-plane/service.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';

const stream = { name: 'items', json_schema: { type: 'object', properties: { id: { type: 'integer' } } },
  supported_sync_modes: ['full_refresh'] };
const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object',
  properties: { token: { type: 'string', airbyte_secret: true } } }, supported_destination_sync_modes: ['append'] });
const check = () => ({ status: 'SUCCEEDED' });
const control = (token) => ({ type: 'CONTROL', control: { type: 'CONNECTOR_CONFIG', emitted_at: 1,
  connectorConfig: { config: { token } } } });
const log = (token) => ({ type: 'LOG', log: { level: 'INFO', message: 'Token ' + token } });

for (const failure of [undefined, 'source', 'destination']) {
  test('persists connector configuration updates' + (failure ? ' when ' + failure + ' storage fails' : ''), async () => {
    const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
    const sourceActor = { spec, check, discover: () => ({ streams: [stream] }), async *read() {
      yield control('source-rotated'); yield log('source-rotated');
    } };
    const destinationActor = { spec, check, async *write(_config, _catalog, messages, onMessage) {
      for await (const _ of messages) {}
      await onMessage(control('destination-rotated'));
      await onMessage(log('destination-rotated'));
    } };
    const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm', connectorRegistryUrl: 'disabled',
      sourceConnectors: { fixture: sourceActor }, destinationConnectors: { fixture: destinationActor } });
    try {
      const workspaceId = store.getDefaultWorkspace().workspaceId;
      const source = store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
        configuration: { token: 'source-original' }, connector: { kind: 'registered', name: 'fixture' } });
      const destination = store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
        configuration: { token: 'destination-original' }, connector: { kind: 'registered', name: 'fixture' } });
      const connection = await service.createConnection({ sourceId: source.sourceId, destinationId: destination.destinationId,
        schedule: { scheduleType: 'manual' }, configurations: { streams: [{ name: 'items', syncMode: 'full_refresh_append' }] } });
      const job = store.createJob(connection.connectionId);
      store.claimNextJob();
      store.startJobAttempt(job.jobId, 1);
      if (failure) {
        const method = failure === 'source' ? 'updateSourceConfiguration' : 'updateDestinationConfiguration';
        store[method] = () => { throw new Error('Storage failed for ' + failure + '-original'); };
        await assert.rejects(service.runSync(job, undefined, 1), /configuration update could not be saved/u);
      } else {
        await service.runSync(job, undefined, 1);
        assert.equal(store.getSource(source.sourceId).configuration.token, 'source-rotated');
        assert.equal(store.getDestination(destination.destinationId).configuration.token, 'destination-rotated');
      }
      const events = store.listJobEvents(job.jobId, 100, 0).data;
      const serialized = JSON.stringify(events);
      assert.doesNotMatch(serialized, /(?:source|destination)-(?:original|rotated)/u);
      if (failure) assert.match(serialized, /configuration update could not be saved/u);
      else assert.match(serialized, /\*\*\*/u);
    } finally { store.close(); }
  });
}
