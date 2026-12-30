import assert from 'node:assert/strict';
import test from 'node:test';
import { ControlPlaneError, ControlPlaneService } from '../../dist/control-plane/service.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';

const stream = { name: 'items', json_schema: { type: 'object', properties: { id: { type: 'integer' } } },
  supported_sync_modes: ['full_refresh'] };
const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' },
  supported_destination_sync_modes: ['append'] });
const actor = { spec, check: () => ({ status: 'SUCCEEDED' }), discover: () => ({ streams: [stream] }) };
const status = (code, message) => (error) => error instanceof ControlPlaneError
  && error.statusCode === code && message.test(error.message);

test('validates workspace ownership, job selection, and active job deletion guards', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm', connectorRegistryUrl: 'disabled',
    sourceConnectors: { fixture: actor }, destinationConnectors: { fixture: actor } });
  try {
    const workspace = await service.createWorkspace({ name: 'Second' });
    const source = (workspaceId) => service.createSource({ name: 'Source', sourceType: 'fixture', workspaceId, configuration: {} });
    const destination = await service.createDestination({ name: 'Destination', destinationType: 'fixture',
      workspaceId: workspace.workspaceId, configuration: {} });
    const foreign = await source(store.getDefaultWorkspace().workspaceId);
    const local = await source(workspace.workspaceId);
    const input = { sourceId: local.sourceId, destinationId: destination.destinationId,
      schedule: { scheduleType: 'manual' }, configurations: { streams: [{ name: 'items', syncMode: 'full_refresh_append' }] } };
    const ownership = status(400, /same workspace/u);
    await assert.rejects(service.getStreamProperties(foreign.sourceId, destination.destinationId), ownership);
    await assert.rejects(service.createConnection({ ...input, sourceId: foreign.sourceId }), ownership);
    await assert.rejects(service.createConnection({ ...input, catalog: {} }), status(400, /not both/u));

    const connection = await service.createConnection(input);
    const empty = store.createConnection({ name: 'Unconfigured', workspaceId: workspace.workspaceId,
      sourceId: local.sourceId, destinationId: destination.destinationId, schedule: { scheduleType: 'manual' } });
    await assert.rejects(service.createJob({ connectionId: empty.connectionId, jobType: 'clear' }), /before clearing data/u);
    await assert.rejects(service.createJob({ connectionId: empty.connectionId, jobType: 'refresh', refreshMode: 'retain_records' }),
      /before refreshing data/u);
    await assert.rejects(service.createJob({ connectionId: connection.connectionId, jobType: 'refresh', refreshMode: 'retain_records' }),
      /No configured streams support/u);
    for (const [name, expected] of [['missing', /not enabled/u], ['items', /does not support/u]]) {
      await assert.rejects(service.createJob({ connectionId: connection.connectionId, jobType: 'refresh',
        refreshMode: 'retain_records', streamDescriptors: [{ name }] }), expected);
    }
    const job = await service.createJob({ connectionId: connection.connectionId });
    await assert.rejects(service.deleteSource(local.sourceId), status(409, /active or retrying job/u));
    await assert.rejects(service.deleteDestination(destination.destinationId), status(409, /active or retrying job/u));
    await assert.rejects(service.deleteWorkspace(workspace.workspaceId), status(409, /active or retrying job/u));
    assert.equal(store.cancelQueuedJob(job.jobId), true);
    await service.deleteSource(local.sourceId);
    await service.deleteDestination(destination.destinationId);
    await service.deleteWorkspace(workspace.workspaceId);
  } finally { store.close(); }
});
