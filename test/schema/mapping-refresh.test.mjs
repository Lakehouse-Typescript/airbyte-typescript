import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { ControlPlaneService } from '../../dist/control-plane/service.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';
import { PostgresControlPlaneStore } from '../../dist/control-plane/postgres-store.js';
import {
  assertMappingJobAllowed,
  completeMappingRefresh,
  requiredMappingRefreshStreams,
  updateMappingRefreshMetadata,
  withoutMappingRefreshMetadata,
} from '../../dist/control-plane/mapping-refresh.js';

const stream = (name, namespace) => ({
  name, ...(namespace === undefined ? {} : { namespace }),
  json_schema: { type: 'object', properties: { id: { type: 'integer' }, value: { type: 'string' } } },
  source_defined_primary_key: [['id']], source_defined_cursor: true, supported_sync_modes: ['incremental'],
});
const catalog = () => ({ streams: [stream('items'), stream('items', 'second')].map((entry) => ({
  stream: entry, sync_mode: 'incremental', destination_sync_mode: 'append_dedup',
})) });
const rename = (field) => ({ name: 'field-renaming', config: { originalFieldName: 'value', newFieldName: field } });
const withMappings = (first, second) => {
  const result = catalog();
  if (first) result.streams[0].mappers = [rename(first)];
  if (second) result.streams[1].mappers = [rename(second)];
  return result;
};
const descriptor = (namespace) => ({ name: 'items', ...(namespace === undefined ? {} : { namespace }) });
const update = (next, previous) => updateMappingRefreshMetadata(next, previous, undefined, undefined, undefined, undefined);

test('tracks mapping revisions by stream and preserves newer edits after a refresh', () => {
  const initial = catalog();
  const changed = update(withMappings('label', 'label'), initial);
  assert.deepEqual(requiredMappingRefreshStreams(changed), [descriptor(), descriptor('second')]);
  const same = update(withMappings('label', 'label'), changed);
  assert.doesNotThrow(() => assertMappingJobAllowed(same, changed, { jobType: 'clear', streamDescriptors: [descriptor()] }));
  assert.throws(() => assertMappingJobAllowed(same, changed, { jobType: 'sync' }), /require a clear/u);
  assert.throws(() => assertMappingJobAllowed(same, changed, { jobType: 'refresh', refreshMode: 'retain_records' }), /require a clear/u);
  const edited = update(withMappings('new_label', 'label'), same);
  assert.throws(() => assertMappingJobAllowed(edited, changed, { jobType: 'clear', streamDescriptors: [descriptor()] }), /changed after/u);
  const completed = completeMappingRefresh(edited, changed, { jobType: 'clear', streamDescriptors: [descriptor(), descriptor('second')] });
  assert.deepEqual(requiredMappingRefreshStreams(completed), [descriptor()]);
  assert.deepEqual(requiredMappingRefreshStreams(completeMappingRefresh(completed, edited, {
    jobType: 'refresh', refreshMode: 'retain_records', streamDescriptors: [descriptor()],
  })), [descriptor()]);
  assert.equal(Object.hasOwn(withoutMappingRefreshMetadata(completed), '_local_mapping_refresh'), false);
  const reordered = withMappings('new_label', 'label');
  reordered.streams[0].mappers[0].config = { newFieldName: 'new_label', originalFieldName: 'value' };
  assert.doesNotThrow(() => assertMappingJobAllowed(update(reordered, edited), edited, {
    jobType: 'clear', streamDescriptors: [descriptor()],
  }));
  const deselected = update({ streams: [edited.streams[1]] }, edited);
  const reselected = update(withMappings('another_label', 'label'), deselected);
  assert.deepEqual(requiredMappingRefreshStreams(reselected), [descriptor(), descriptor('second')]);
});

async function exercise(store) {
  const workspaceId = (await store.getDefaultWorkspace()).workspaceId;
  const source = await store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
    configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
  const destination = await store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
    configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
  const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' },
    supported_destination_sync_modes: ['append_dedup'] });
  const check = () => ({ status: 'SUCCEEDED' });
  const written = [];
  const cleared = [];
  const sourceActor = { spec, check, discover: () => ({ streams: catalog().streams.map((entry) => entry.stream) }),
    async *read(_config, selected) {
      for (const { stream: entry } of selected.streams) {
        yield { type: 'RECORD', record: { stream: entry.name,
          ...(entry.namespace === undefined ? {} : { namespace: entry.namespace }), data: { id: 1, value: 'a' }, emitted_at: 1 } };
        yield { type: 'STATE', state: { type: 'STREAM', stream: {
          stream_descriptor: { name: entry.name, ...(entry.namespace === undefined ? {} : { namespace: entry.namespace }) },
          stream_state: { offset: 1 },
        } } };
      }
    } };
  const destinationActor = { spec, check,
    async clear(_config, selected) { cleared.push(...selected.streams.map(({ stream: entry }) => entry)); },
    async *write(_config, _selected, messages) {
      for await (const message of messages) {
        if (message.type === 'RECORD') written.push(message.record);
        if (message.type === 'STATE') yield message.state;
      }
    } };
  const service = new ControlPlaneService(store, { dataDirectory: '/unused',
    sourceConnectors: { fixture: sourceActor }, destinationConnectors: { fixture: destinationActor } });
  const connection = await service.createConnection({ name: 'Connection', sourceId: source.sourceId,
    destinationId: destination.destinationId, namespaceDefinition: 'source',
    schedule: { scheduleType: 'basic', basicTiming: 'EVERY1HOUR' },
    catalog: { ...catalog(), _local_mapping_refresh: { forged: { required: true } } } });
  const id = connection.connectionId;
  assert.equal(connection.mappingRefreshRequired, undefined);
  assert.equal(Object.hasOwn(connection.catalog, '_local_mapping_refresh'), false);
  await store.setNextRunAt(id, new Date(0).toISOString());
  const changed = await service.updateConnection(id, { catalog: withMappings('label', 'label') });
  assert.deepEqual(changed.mappingRefreshRequired, [descriptor(), descriptor('second')]);
  assert.equal(Object.hasOwn(changed.catalog, '_local_mapping_refresh'), false);
  await assert.rejects(service.createJob({ connectionId: id }), (error) => error.statusCode === 409);
  await assert.rejects(service.createJob({ connectionId: id, jobType: 'refresh',
    streamDescriptors: [descriptor()], refreshMode: 'retain_records' }), (error) => error.statusCode === 409);
  assert.deepEqual(await store.claimDueSchedules(new Date().toISOString(), 10), []);

  async function claim(type, selected, mode) {
    const job = await service.createJob({ connectionId: id, jobType: type, streamDescriptors: selected,
      ...(mode === undefined ? {} : { refreshMode: mode }) });
    const claim = await store.claimNextJob();
    assert.equal(claim.job.jobId, job.jobId);
    return claim.job;
  }
  async function finish(job, result) {
    await store.completeJob(job.jobId, result);
    await store.releaseJobClaim(job.jobId);
  }

  const failed = await claim('clear', [descriptor()]);
  await store.failJob(failed.jobId, 'Fixture failure');
  await store.releaseJobClaim(failed.jobId);
  assert.deepEqual(requiredMappingRefreshStreams((await store.getConnection(id)).catalog), [descriptor(), descriptor('second')]);

  const stale = await claim('clear', [descriptor()]);
  await service.updateConnection(id, { catalog: withMappings('new_label', 'label') });
  await assert.rejects(service.runClear(stale), /changed after/u);
  await store.failJob(stale.jobId, 'Mapping changed');
  await store.releaseJobClaim(stale.jobId);

  const clear = await claim('clear', [descriptor()]);
  const clearResult = await service.runClear(clear);
  assert.equal(cleared.length, 1);
  await service.updateConnection(id, { catalog: withMappings('newer_label', 'label') });
  await finish(clear, clearResult);
  assert.deepEqual(requiredMappingRefreshStreams((await store.getConnection(id)).catalog), [descriptor(), descriptor('second')]);

  const retry = await claim('clear', [descriptor()]);
  await finish(retry, await service.runClear(retry));
  assert.deepEqual(requiredMappingRefreshStreams((await store.getConnection(id)).catalog), [descriptor('second')]);
  assert.deepEqual(await store.claimDueSchedules(new Date().toISOString(), 10), []);

  const partial = await claim('refresh', [descriptor('second')], 'remove_records');
  const partialResult = await service.runSync(partial);
  await finish(partial, { ...partialResult, recordsRejected: 1 });
  assert.deepEqual(requiredMappingRefreshStreams((await store.getConnection(id)).catalog), [descriptor('second')]);

  const refresh = await claim('refresh', [descriptor('second')], 'remove_records');
  await finish(refresh, await service.runSync(refresh));
  assert.equal(written.at(-1).data.label, 'a');
  assert.deepEqual(requiredMappingRefreshStreams((await store.getConnection(id)).catalog), []);
  assert.equal((await service.getConnection(id)).mappingRefreshRequired, undefined);
  const due = await store.claimDueSchedules(new Date().toISOString(), 10);
  assert.equal(due.length, 1);
  assert.equal(due[0].connectionId, id);
  await store.cancelQueuedJob(due[0].jobId);
}

test('SQLite enforces mapping refreshes across edits, failures, and scheduled syncs', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try { await exercise(store); } finally { store.close(); }
});

test('preserves encrypted mapping revisions when the same key is submitted again', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try {
    const workspaceId = store.getDefaultWorkspace().workspaceId;
    const source = store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
      configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
    const destination = store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
      configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
    const service = new ControlPlaneService(store, { dataDirectory: '/unused' });
    const encrypted = (key) => {
      const result = catalog();
      result.streams[0].mappers = [{ name: 'encryption', config: {
        targetField: 'value', algorithm: 'AES', mode: 'CTR', padding: 'NoPadding', key,
      } }];
      return result;
    };
    const key = '00112233445566778899aabbccddeeff';
    const connection = await service.createConnection({ sourceId: source.sourceId,
      destinationId: destination.destinationId, catalog: encrypted(key) });
    const id = connection.connectionId;
    assert.equal((await service.updateConnection(id, { catalog: connection.catalog })).mappingRefreshRequired, undefined);
    assert.equal((await service.updateConnection(id, { catalog: encrypted(key) })).mappingRefreshRequired, undefined);
    const changed = await service.updateConnection(id, { catalog: encrypted('ffeeddccbbaa99887766554433221100') });
    assert.deepEqual(changed.mappingRefreshRequired, [descriptor()]);
  } finally { store.close(); }
});

test('tracks mappings from discovered stream configurations', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try {
    const workspaceId = store.getDefaultWorkspace().workspaceId;
    const source = store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
      configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
    const destination = store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
      configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
    const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' },
      supported_destination_sync_modes: ['append_dedup'] });
    const service = new ControlPlaneService(store, { dataDirectory: '/unused',
      sourceConnectors: { fixture: { spec, discover: () => ({ streams: [stream('items')] }) } },
      destinationConnectors: { fixture: { spec } } });
    const configurations = (field) => ({ streams: [{ name: 'items', syncMode: 'incremental_deduped_history',
      mappers: [rename(field)] }] });
    const connection = await service.createConnection({ sourceId: source.sourceId,
      destinationId: destination.destinationId, configurations: configurations('label') });
    const id = connection.connectionId;
    assert.equal((await service.updateConnection(id, { configurations: configurations('label') })).mappingRefreshRequired, undefined);
    const changed = await service.updateConnection(id, { configurations: configurations('new_label') });
    assert.deepEqual(changed.mappingRefreshRequired, [descriptor()]);
  } finally { store.close(); }
});

test('PostgreSQL enforces mapping refreshes across edits, failures, and scheduled syncs', {
  skip: !process.env.AIRBYTE_TEST_POSTGRES_URL,
}, async () => {
  const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;
  const schema = 'airbyte_mapping_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString });
  const pool = new pg.Pool({ connectionString, options: '-c search_path=' + schema });
  let store;
  try {
    await admin.query('CREATE SCHEMA ' + schema);
    store = await PostgresControlPlaneStore.connect({ pool, secretsKey: 'a'.repeat(32) });
    assert.equal(await store.acquireWorkerOwnership('mapping-test'), true);
    await exercise(store);
  } finally {
    await store?.releaseWorkerOwnership('mapping-test');
    await store?.close();
    await pool.end();
    try { await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE'); } finally { await admin.end(); }
  }
});
