import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { setImmediate } from 'node:timers/promises';
import pg from 'pg';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';
import { PostgresControlPlaneStore } from '../../dist/control-plane/postgres-store.js';
import { ConnectionUpdateConflictError } from '../../dist/control-plane/repository-errors.js';
import { ControlPlaneError, ControlPlaneService } from '../../dist/control-plane/service.js';

async function fixture(store) {
  const workspaceId = (await store.getDefaultWorkspace()).workspaceId;
  const source = await store.createSource({ name: 'Source', sourceType: 'sqlite', workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  const destination = await store.createDestination({ name: 'Destination', destinationType: 'sqlite', workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  const connection = await store.createConnection({ name: 'Original', workspaceId,
    sourceId: source.sourceId, destinationId: destination.destinationId,
    schedule: { scheduleType: 'basic', basicTiming: 'EVERY1HOUR' } });
  return { workspaceId, connection };
}

async function exercise(store) {
  assert.equal(await store.acquireWorkerOwnership('conflict-test'), true);
  const { workspaceId, connection } = await fixture(store);
  const original = await store.getConnection(connection.connectionId);
  const updated = await store.updateConnection({ ...original, name: 'New name' }, original);
  await assert.rejects(async () => store.updateConnection({ ...original, name: 'Stale name' }, original),
    ConnectionUpdateConflictError);
  await assert.rejects(async () => store.updateConnectionWithNotification(
    { ...original, status: 'inactive' }, 'connection_update_action_required', {}, original,
  ), ConnectionUpdateConflictError);
  assert.deepEqual(await store.getConnection(connection.connectionId), updated);

  await store.rescheduleConnection(connection.connectionId, new Date('2025-01-01T09:00:00.000Z'));
  await assert.rejects(async () => store.updateConnection({ ...updated, name: 'Stale schedule' }, updated),
    ConnectionUpdateConflictError);
  const scheduled = await store.getConnection(connection.connectionId);
  assert.equal(scheduled.nextRunAt, '2025-01-01T10:00:00.000Z');

  const job = await store.createJob(connection.connectionId);
  const claim = await store.claimNextJob();
  try {
    assert.equal(claim.job.jobId, job.jobId);
    const snapshot = await store.getConnection(connection.connectionId);
    const changed = await store.updateConnection({ ...snapshot, name: 'Edited during discovery' }, snapshot);
    const empty = { streams: [] };
    await assert.rejects(async () => store.prepareSyncJobCatalog(
      job.jobId, empty, empty, empty, undefined, undefined, snapshot,
    ), ConnectionUpdateConflictError);
    assert.deepEqual(await store.getConnection(connection.connectionId), changed);
    assert.equal(await store.getJobCatalog(job.jobId), undefined);
    assert.deepEqual(await store.prepareSyncJobCatalog(
      job.jobId, empty, empty, empty, undefined, undefined, changed,
    ), empty);
    assert.deepEqual(await store.getJobCatalog(job.jobId), empty);
  } finally {
    if (claim) await store.releaseJobClaim(claim.job.jobId);
  }

  const first = await store.createSecret(workspaceId, 'original');
  const [second, third] = await Promise.all([
    store.createSecret(workspaceId, 'second', first),
    store.createSecret(workspaceId, 'third', first),
  ]);
  assert.notEqual(second, third);
  assert.equal(await store.getSecret(workspaceId, second), 'second');
  assert.equal(await store.getSecret(workspaceId, third), 'third');
  assert.equal(await store.getSecret(workspaceId, first), 'original');
}

test('SQLite rejects stale connection and catalog writes and preserves secret versions', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try { await exercise(store); } finally { store.releaseWorkerOwnership('conflict-test'); store.close(); }
});

test('PostgreSQL rejects stale connection and catalog writes and preserves secret versions', {
  skip: !process.env.AIRBYTE_TEST_POSTGRES_URL,
}, async () => {
  const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;
  const schema = 'airbyte_conflict_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString });
  const pool = new pg.Pool({ connectionString, options: '-c search_path=' + schema });
  let store;
  try {
    await admin.query('CREATE SCHEMA ' + schema);
    store = await PostgresControlPlaneStore.connect({ pool, secretsKey: 'a'.repeat(32) });
    await exercise(store);
  } finally {
    await store?.releaseWorkerOwnership('conflict-test');
    await store?.close();
    await pool.end();
    try { await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE'); } finally { await admin.end(); }
  }
});

test('Connection API reports a conflict when a schedule changes during an edit', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try {
    const { connection } = await fixture(store);
    const update = store.updateConnection.bind(store);
    store.updateConnection = (value, expected) => {
      store.rescheduleConnection(connection.connectionId, new Date('2025-01-01T09:00:00.000Z'));
      return update(value, expected);
    };
    const service = new ControlPlaneService(store, { dataDirectory: '.' });
    await assert.rejects(() => service.updateConnection(connection.connectionId, { name: 'New name' }),
      (error) => error instanceof ControlPlaneError && error.statusCode === 409);
    const current = store.getConnection(connection.connectionId);
    assert.equal(current.name, 'Original');
    assert.equal(current.nextRunAt, '2025-01-01T10:00:00.000Z');
  } finally { store.close(); }
});

test('A conflicting connection edit removes its new encryption secrets', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try {
    const { workspaceId, connection } = await fixture(store);
    const existingSecret = store.createSecret(workspaceId, 'keep');
    const createSecret = store.createSecret.bind(store);
    const created = [];
    store.createSecret = (...args) => {
      const coordinate = createSecret(...args);
      created.push(coordinate);
      return coordinate;
    };
    const update = store.updateConnection.bind(store);
    store.updateConnection = (value, expected) => {
      store.rescheduleConnection(connection.connectionId, new Date('2025-01-01T09:00:00.000Z'));
      return update(value, expected);
    };
    const catalog = { streams: [{ stream: { name: 'items', json_schema: {
      type: 'object', properties: { code: { type: 'string' } },
    }, supported_sync_modes: ['full_refresh'] }, sync_mode: 'full_refresh', destination_sync_mode: 'append',
    mappers: [{ name: 'encryption', config: { targetField: 'code', algorithm: 'AES', mode: 'CTR',
      padding: 'NoPadding', key: '00112233445566778899aabbccddeeff' } }] }] };
    const service = new ControlPlaneService(store, { dataDirectory: '.' });
    await assert.rejects(() => service.updateConnection(connection.connectionId, { catalog }),
      (error) => error instanceof ControlPlaneError && error.statusCode === 409);
    assert.equal(created.length, 1);
    assert.equal(store.getSecret(workspaceId, created[0]), undefined);
    assert.equal(store.getSecret(workspaceId, existingSecret), 'keep');
    assert.equal(store.getConnection(connection.connectionId).catalog, undefined);
  } finally { store.close(); }
});

test('Failed mapper updates clean up writes that finish after another mapper fails', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try {
    const { workspaceId } = await fixture(store);
    const createSecret = store.createSecret.bind(store);
    let finishWrite;
    const gate = new Promise((resolve) => { finishWrite = resolve; });
    let created;
    store.createSecret = async (...args) => {
      await gate;
      created = createSecret(...args);
      return created;
    };
    const stream = (name, key) => ({ stream: { name }, mappers: [{ name: 'encryption', config: { key } }] });
    const catalog = { streams: [stream('first', { _secret: 'missing' }), stream('second', 'new key')] };
    const service = new ControlPlaneService(store, { dataDirectory: '.' });
    const result = service.persistConnectionMapperSecrets(workspaceId, { catalog }).catch((error) => error);
    await setImmediate();
    finishWrite();
    assert.ok((await result) instanceof ControlPlaneError);
    assert.ok(created);
    assert.equal(store.getSecret(workspaceId, created), undefined);
  } finally { store.close(); }
});

test('Concurrent identical mapper addresses share their secret write', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try {
    const { workspaceId } = await fixture(store);
    const createSecret = store.createSecret.bind(store);
    let writes = 0;
    store.createSecret = async (...args) => {
      writes += 1;
      await setImmediate();
      return createSecret(...args);
    };
    const stream = { stream: { name: 'items' }, mappers: [{ name: 'encryption', config: { key: 'new key' } }] };
    const service = new ControlPlaneService(store, { dataDirectory: '.' });
    const saved = await service.persistConnectionMapperSecrets(workspaceId, { catalog: { streams: [stream, stream] } });
    assert.equal(writes, 1);
    assert.deepEqual(saved.catalog.streams[0].mappers, saved.catalog.streams[1].mappers);
  } finally { store.close(); }
});

test('Connection creation cleans up new mapper keys when dependencies change', async () => {
  for (const change of ['source deleted', 'destination deleted', 'source moved', 'workspace deleted']) {
    const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
    try {
      const workspaceId = store.getDefaultWorkspace().workspaceId;
      const other = store.createWorkspace('Other').workspaceId;
      const source = store.createSource({ name: 'Source', sourceType: 'sqlite', workspaceId,
        configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
      const destination = store.createDestination({ name: 'Destination', destinationType: 'sqlite', workspaceId,
        configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
      const existingSecret = store.createSecret(other, 'keep');
      const createSecret = store.createSecret.bind(store);
      const created = [];
      store.createSecret = (...args) => {
        const coordinate = createSecret(...args);
        created.push(coordinate);
        return coordinate;
      };
      const createConnection = store.createConnection.bind(store);
      store.createConnection = (input) => {
        if (change === 'source deleted') store.deleteSource(source.sourceId);
        if (change === 'destination deleted') store.deleteDestination(destination.destinationId);
        if (change === 'source moved') store.updateSource({ ...source, workspaceId: other });
        if (change === 'workspace deleted') store.deleteWorkspace(workspaceId);
        return createConnection(input);
      };
      const catalog = { streams: [{ stream: { name: 'items', json_schema: { type: 'object',
        properties: { code: { type: 'string' } } }, supported_sync_modes: ['full_refresh'] },
      sync_mode: 'full_refresh', destination_sync_mode: 'append',
      mappers: [{ name: 'encryption', config: { targetField: 'code', algorithm: 'AES', mode: 'CTR',
        padding: 'NoPadding', key: '00112233445566778899aabbccddeeff' } }] }] };
      const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm' });
      await assert.rejects(service.createConnection({ sourceId: source.sourceId, destinationId: destination.destinationId,
        schedule: { scheduleType: 'manual' }, catalog }), (error) => error instanceof ControlPlaneError
          && error.statusCode === (change === 'source moved' ? 409 : 404), change);
      assert.equal(created.length, 1, change);
      assert.equal(store.getSecret(workspaceId, created[0]), undefined, change);
      assert.equal(store.getSecret(other, existingSecret), 'keep', change);
      assert.equal(store.listConnections([workspaceId], 10, 0).data.length, 0, change);
    } finally { store.close(); }
  }
});
