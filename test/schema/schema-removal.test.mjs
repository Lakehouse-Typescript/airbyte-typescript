import assert from 'node:assert/strict';
import test from 'node:test';
import { mergeSourceCatalogChanges } from '../../dist/control-plane/stream-config.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';
import { ControlPlaneService } from '../../dist/control-plane/service.js';

const stream = (namespace) => ({ name: 'items', namespace, json_schema: {
  type: 'object', properties: { id: { type: 'integer' } },
}, supported_sync_modes: ['full_refresh'] });
const previous = { streams: [stream('sales'), stream('finance')] };
const discovered = { streams: [stream('finance')] };
const configurations = { streams: [{ name: 'items', namespace: 'sales' }, { name: 'items', namespace: 'finance' }] };

test('stream removal is reported without marking it as a breaking change', () => {
  for (const includeNewStreams of [false, true]) {
    const merged = mergeSourceCatalogChanges(configurations, previous, discovered, undefined, includeNewStreams);
    assert.deepEqual(merged.removedStreams, ['sales.items']);
    assert.deepEqual(merged.breakingChanges, []);
    assert.deepEqual(merged.configurations.streams.map((entry) => entry.namespace), ['finance']);
  }
});

for (const policy of ['approve_changes', 'propagate_fields', 'propagate_all', 'stop_on_change']) {
  test(`selected stream removal under ${policy}`, async () => {
    const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
    let current = previous;
    const reads = [];
    const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' },
      supported_destination_sync_modes: ['append'] });
    const check = () => ({ status: 'SUCCEEDED' });
    const sourceActor = { spec, check, discover: () => current, async *read(_config, catalog) { reads.push(catalog); } };
    const destinationActor = { spec, check, async *write(_config, _catalog, messages) { for await (const _ of messages) {} } };
    try {
      const workspaceId = store.getDefaultWorkspace().workspaceId;
      const source = store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
        configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
      const destination = store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
        configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
      const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm',
        sourceConnectors: { fixture: sourceActor }, destinationConnectors: { fixture: destinationActor } });
      const connection = await service.createConnection({ sourceId: source.sourceId, destinationId: destination.destinationId,
        schedule: { scheduleType: 'manual' }, namespaceDefinition: 'source', schemaChangePolicy: policy, configurations });
      store.createJob(connection.connectionId);
      const { job } = store.claimNextJob();
      store.startJobAttempt(job.jobId, 1);
      current = discovered;
      if (policy === 'stop_on_change') {
        await assert.rejects(service.runSync(job, undefined, 1), /paused.*schema change policy/iu);
        assert.equal(store.getConnection(connection.connectionId).status, 'inactive');
        assert.equal(reads.length, 0);
      } else {
        const result = await service.runSync(job, undefined, 1);
        assert.deepEqual(reads[0].streams.map((entry) => entry.stream.namespace), ['finance']);
        assert.deepEqual(store.getJobCatalog(job.jobId).streams.map((entry) => entry.stream.namespace), ['finance']);
        const saved = store.getConnection(connection.connectionId);
        if (policy === 'approve_changes') {
          assert.deepEqual(saved.sourceCatalog, previous);
          assert.deepEqual(saved.pendingSourceCatalog, discovered);
          assert.equal(saved.configurations.streams.length, 2);
          store.completeJob(job.jobId, result);
          store.releaseJobClaim(job.jobId);
          const nextJob = store.createJob(connection.connectionId);
          assert.equal(store.claimNextJob().job.jobId, nextJob.jobId);
          store.startJobAttempt(nextJob.jobId, 1);
          current = previous;
          const nextResult = await service.runSync(nextJob, undefined, 1);
          assert.deepEqual(reads[1].streams.map((entry) => entry.stream.namespace), ['sales', 'finance']);
          assert.equal(store.getConnection(connection.connectionId).pendingSourceCatalog, undefined);
          store.completeJob(nextJob.jobId, nextResult);
          store.releaseJobClaim(nextJob.jobId);
          const finalJob = store.createJob(connection.connectionId);
          assert.equal(store.claimNextJob().job.jobId, finalJob.jobId);
          store.startJobAttempt(finalJob.jobId, 1);
          current = { streams: [] };
          await assert.rejects(service.runSync(finalJob, undefined, 1), /no selected streams remain/iu);
          assert.equal(store.getConnection(connection.connectionId).status, 'inactive');
          assert.equal(reads.length, 2);
        } else {
          assert.deepEqual(saved.sourceCatalog, discovered);
          assert.equal(saved.configurations.streams.length, 1);
        }
      }
    } finally { store.close(); }
  });
}
