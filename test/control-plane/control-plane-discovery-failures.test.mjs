import assert from 'node:assert/strict';
import test from 'node:test';
import { ControlPlaneService } from '../../dist/control-plane/service.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';

const stream = () => ({
  name: 'items',
  supported_sync_modes: ['full_refresh', 'incremental'],
  default_cursor_field: ['updated'],
  json_schema: { type: 'object', properties: {
    id: { type: 'integer' }, updated: { type: 'string' }, optional: { type: 'string' },
  } },
});
const catalog = () => ({ streams: [stream()] });
const spec = () => ({
  protocol_version: '0.19.0',
  connectionSpecification: { type: 'object', properties: { api_key: { type: 'string', airbyte_secret: true } } },
  supported_destination_sync_modes: ['append'],
});
const check = () => ({ status: 'SUCCEEDED' });

async function fixture(configurations) {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  let discover = () => catalog();
  const reads = [];
  const sourceActor = {
    spec, check, discover: (...args) => discover(...args),
    async *read(_config, selected) { reads.push(selected); },
  };
  const destinationActor = { spec, check, async *write(_config, _selected, messages) {
    for await (const _message of messages) {}
  } };
  const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm', connectorRegistryUrl: 'disabled',
    sourceConnectors: { fixture: sourceActor }, destinationConnectors: { fixture: destinationActor } });
  try {
    const workspaceId = store.getDefaultWorkspace().workspaceId;
    const source = store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
      configuration: { api_key: 'private-value' }, connector: { kind: 'registered', name: 'fixture' } });
    const destination = store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
      configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
    const connection = await service.createConnection({ sourceId: source.sourceId, destinationId: destination.destinationId,
      schedule: { scheduleType: 'manual' }, namespaceDefinition: 'source', schemaChangePolicy: 'propagate_fields',
      configurations: { streams: [{ name: 'items', ...configurations }] } });
    return { store, service, connection, reads, setDiscover(value) { discover = value; }, start(type = 'sync', descriptors) {
      const job = store.createJob(connection.connectionId, type, descriptors);
      assert.equal(store.claimNextJob().job.jobId, job.jobId);
      store.startJobAttempt(job.jobId, 1);
      return job;
    } };
  } catch (error) {
    store.close();
    throw error;
  }
}

test('discovery failures redact secrets and preserve cancellation errors', async () => {
  const f = await fixture({});
  try {
    const job = f.start();
    f.setDiscover(() => { throw new Error('Request failed with private-value'); });
    await assert.rejects(f.service.runSync(job, undefined, 1), /Request failed with \*{10}/u);
    f.setDiscover(() => { throw 'Failure with private-value'; });
    await assert.rejects(f.service.runSync(job, undefined, 1), /Failure with \*{10}/u);
    const controller = new AbortController();
    const cancelled = new Error('Discovery cancelled');
    f.setDiscover((_configuration, signal) => {
      assert.equal(signal, controller.signal);
      controller.abort(cancelled);
      throw cancelled;
    });
    await assert.rejects(f.service.runSync(job, controller.signal, 1), (error) => error === cancelled);
    assert.equal(f.store.getConnection(f.connection.connectionId).status, 'active');
    assert.equal(f.reads.length, 0);
  } finally { f.store.close(); }
});

test('pauses when a source no longer supports the selected sync mode', async () => {
  const f = await fixture({ syncMode: 'incremental_append', cursorField: ['updated'] });
  try {
    const next = stream();
    next.supported_sync_modes = ['full_refresh'];
    f.setDiscover(() => ({ streams: [next] }));
    const job = f.start();
    await assert.rejects(f.service.runSync(job, undefined, 1), /paused.*does not support incremental/iu);
    const saved = f.store.getConnection(f.connection.connectionId);
    assert.equal(saved.status, 'inactive');
    assert.deepEqual(saved.pendingSourceCatalog, { streams: [next] });
    assert.equal(f.reads.length, 0);
    const events = f.store.listJobEvents(job.jobId, 20, 0).data;
    assert.ok(events.some(({ message }) => message.type === 'LOG' && message.log?.level === 'WARN'));
  } finally { f.store.close(); }
});

test('pauses when propagation removes every selected stream', async () => {
  const f = await fixture({});
  try {
    f.setDiscover(() => ({ streams: [] }));
    const job = f.start();
    await assert.rejects(f.service.runSync(job, undefined, 1), /no selected streams remain after updating/iu);
    assert.equal(f.store.getConnection(f.connection.connectionId).status, 'inactive');
    assert.equal(f.reads.length, 0);
  } finally { f.store.close(); }
});

test('builds a catalog for saved configurations without a cached catalog', async () => {
  const f = await fixture({ syncMode: 'incremental_append', cursorField: ['updated'] });
  try {
    const saved = f.store.getConnection(f.connection.connectionId);
    delete saved.catalog;
    delete saved.sourceCatalog;
    f.store.updateConnection(saved);
    const job = f.start();
    f.setDiscover(() => { throw new Error('Request failed with private-value'); });
    await assert.rejects(f.service.runSync(job, undefined, 1), /Request failed with \*{10}/u);

    const controller = new AbortController();
    const cancelled = new Error('Discovery cancelled');
    f.setDiscover((_config, signal) => {
      assert.equal(signal, controller.signal);
      controller.abort(cancelled);
      throw cancelled;
    });
    await assert.rejects(f.service.runSync(job, controller.signal, 1), (error) => error === cancelled);

    f.setDiscover(catalog);
    const result = await f.service.runSync(job, undefined, 1);
    assert.equal(result.status, 'SUCCEEDED');
    assert.equal(f.reads.length, 1);
    assert.deepEqual(f.reads[0].streams[0].cursor_field, ['updated']);
    assert.equal(f.store.getConnection(f.connection.connectionId).status, 'active');
  } finally { f.store.close(); }
});

test('refreshes an incremental stream after rebuilding a missing catalog', async () => {
  const f = await fixture({ syncMode: 'incremental_append', cursorField: ['updated'] });
  try {
    const job = await f.service.createJob({
      connectionId: f.connection.connectionId,
      jobType: 'refresh',
      refreshMode: 'retain_records',
      streamDescriptors: [{ name: 'items' }],
    });
    const saved = f.store.getConnection(f.connection.connectionId);
    delete saved.catalog;
    delete saved.sourceCatalog;
    f.store.updateConnection(saved);
    assert.equal(f.store.claimNextJob().job.jobId, job.jobId);
    f.store.startJobAttempt(job.jobId, 1);
    f.setDiscover(() => { throw new Error('Refresh failed with private-value'); });
    await assert.rejects(f.service.runSync(job, undefined, 1), /Refresh failed with \*{10}/u);
    const controller = new AbortController();
    const cancelled = new Error('Refresh cancelled');
    f.setDiscover((_config, signal) => {
      assert.equal(signal, controller.signal);
      controller.abort(cancelled);
      throw cancelled;
    });
    await assert.rejects(f.service.runSync(job, controller.signal, 1), (error) => error === cancelled);
    f.setDiscover(catalog);
    const result = await f.service.runSync(job, undefined, 1);
    assert.equal(result.status, 'SUCCEEDED');
    assert.equal(f.reads.length, 1);
    assert.deepEqual(f.reads[0].streams[0].cursor_field, ['updated']);
  } finally { f.store.close(); }
});
