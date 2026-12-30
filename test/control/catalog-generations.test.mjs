import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import pg from 'pg';
import { SqliteDestination } from '../../dist/connectors/sqlite.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';
import { PostgresControlPlaneStore } from '../../dist/control-plane/postgres-store.js';
import { ControlPlaneService } from '../../dist/control-plane/service.js';
import { prepareRefreshCatalog, prepareSyncCatalog, streamGenerationKey } from '../../dist/control-plane/catalog-generations.js';

const stream = { name: 'items', json_schema: { type: 'object', properties: { id: { type: 'integer' } } },
  source_defined_primary_key: [['id']], source_defined_cursor: true, supported_sync_modes: ['incremental'] };
const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup' }] };
const descriptors = [{ name: 'items' }];

async function exerciseClaims(store) {
  for (const type of ['clear', 'refresh']) {
      const workspaceId = (await store.getDefaultWorkspace()).workspaceId;
      const source = await store.createSource({ name: 'Source', sourceType: 'sqlite', workspaceId,
        configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
      const destination = await store.createDestination({ name: 'Destination', destinationType: 'sqlite', workspaceId,
        configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
      const connection = await store.createConnection({ name: 'Connection', workspaceId, sourceId: source.sourceId,
        destinationId: destination.destinationId, schedule: { scheduleType: 'manual' },
        catalog: { streams: [{ ...catalog.streams[0], generation_id: 4, minimum_generation_id: 2 }] } });
      const job = await store.createJob(connection.connectionId, type, descriptors, type === 'refresh' ? 'remove_records' : undefined);
      assert.equal((await store.claimNextJob()).job.jobId, job.jobId);
      assert.equal((await store.getJobCatalog(job.jobId)).streams[0].minimum_generation_id, 5);
      await store.cancelJob(job.jobId);
      await store.releaseJobClaim(job.jobId);
      const sync = await store.createJob(connection.connectionId);
      assert.equal((await store.claimNextJob()).job.jobId, sync.jobId);
      assert.equal((await store.getJobCatalog(sync.jobId)).streams[0].minimum_generation_id, 2);
      await store.cancelJob(sync.jobId);
      await store.releaseJobClaim(sync.jobId);
      const next = await store.createJob(connection.connectionId, type, descriptors, type === 'refresh' ? 'remove_records' : undefined);
      assert.equal((await store.claimNextJob()).job.jobId, next.jobId);
      await store.activateJobGenerations(next.jobId);
      assert.equal((await store.getConnection(connection.connectionId)).catalog.streams[0].minimum_generation_id, 5);
      await store.cancelJob(next.jobId);
      await store.releaseJobClaim(next.jobId);
  }
}

async function exerciseFullRefreshClaim(store) {
  const workspaceId = (await store.getDefaultWorkspace()).workspaceId;
  const source = await store.createSource({ name: 'Source', sourceType: 'sqlite', workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  const destination = await store.createDestination({ name: 'Destination', destinationType: 'sqlite', workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  const fullRefresh = { streams: [{ ...catalog.streams[0], sync_mode: 'full_refresh',
    destination_sync_mode: 'overwrite', generation_id: 4, minimum_generation_id: 2, sync_id: 4 }] };
  const connection = await store.createConnection({ name: 'Connection', workspaceId, sourceId: source.sourceId,
    destinationId: destination.destinationId, schedule: { scheduleType: 'manual' }, catalog: fullRefresh });
  const job = await store.createJob(connection.connectionId);
  assert.equal((await store.claimNextJob()).job.jobId, job.jobId);
  assert.equal((await store.getJobCatalog(job.jobId)).streams[0].minimum_generation_id, 5);
  assert.equal((await store.getConnection(connection.connectionId)).catalog.streams[0].minimum_generation_id, 2);
  await store.cancelJob(job.jobId);
  await store.releaseJobClaim(job.jobId);
  const next = await store.createJob(connection.connectionId);
  assert.equal((await store.claimNextJob()).job.jobId, next.jobId);
  await store.prepareSyncJobCatalog(next.jobId, fullRefresh, { streams: [] }, { streams: [stream] });
  assert.equal((await store.getConnection(connection.connectionId)).catalog.streams[0].minimum_generation_id, 2);
  await store.activateJobGenerations(next.jobId);
  await store.activateJobGenerations(next.jobId);
  assert.equal((await store.getConnection(connection.connectionId)).catalog.streams[0].minimum_generation_id, 5);
  await store.cancelJob(next.jobId);
  await store.releaseJobClaim(next.jobId);
}

async function exerciseSelectedActivation(store) {
  const workspaceId = (await store.getDefaultWorkspace()).workspaceId;
  const source = await store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
    configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
  const destination = await store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
    configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
  const untouched = { ...stream, name: 'untouched', supported_sync_modes: ['full_refresh'] };
  const current = { streams: [
    catalog.streams[0],
    { stream: untouched, sync_mode: 'full_refresh', destination_sync_mode: 'overwrite' },
    { ...catalog.streams[0], stream: { ...stream, name: 'existing' },
      generation_id: 7, minimum_generation_id: 3, sync_id: 6 },
  ] };
  const connection = await store.createConnection({ name: 'Connection', workspaceId, sourceId: source.sourceId,
    destinationId: destination.destinationId, schedule: { scheduleType: 'manual' }, catalog: current });
  const refresh = await store.createJob(connection.connectionId, 'refresh', descriptors, 'remove_records');
  assert.equal((await store.claimNextJob()).job.jobId, refresh.jobId);
  await store.activateJobGenerations(refresh.jobId);
  const active = (await store.getConnection(connection.connectionId)).catalog;
  assert.deepEqual(active.streams[1], current.streams[1]);
  assert.deepEqual(active.streams[2], current.streams[2]);
  await store.cancelJob(refresh.jobId);
  await store.releaseJobClaim(refresh.jobId);
  const sync = await store.createJob(connection.connectionId);
  assert.equal((await store.claimNextJob()).job.jobId, sync.jobId);
  const prepared = await store.getJobCatalog(sync.jobId);
  assert.equal(prepared.streams[1].generation_id, 0);
  await store.cancelJob(sync.jobId);
  await store.releaseJobClaim(sync.jobId);
}

async function exerciseGenerationPreservation(store) {
  const workspaceId = (await store.getDefaultWorkspace()).workspaceId;
  const source = await store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
    configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
  const destination = await store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
    configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
  const initial = { streams: [{ ...catalog.streams[0], generation_id: 4, minimum_generation_id: 2, sync_id: 6 }] };
  const connection = await store.createConnection({ name: 'Connection', workspaceId, sourceId: source.sourceId,
    destinationId: destination.destinationId, schedule: { scheduleType: 'manual' }, catalog: initial });
  const clear = await store.createJob(connection.connectionId, 'clear', descriptors);
  assert.equal((await store.claimNextJob()).job.jobId, clear.jobId);
  await store.activateJobGenerations(clear.jobId);
  await store.cancelJob(clear.jobId);
  await store.releaseJobClaim(clear.jobId);
  const active = (await store.getConnection(connection.connectionId)).catalog.streams[0];
  assert.equal(active.generation_id, 5);
  assert.equal(active.minimum_generation_id, 5);
  const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' },
    supported_destination_sync_modes: ['append_dedup'] });
  const service = new ControlPlaneService(store, { dataDirectory: '/unused',
    sourceConnectors: { fixture: { spec, discover: () => ({ streams: [stream] }) } },
    destinationConnectors: { fixture: { spec } } });
  for (const id of [0, 100]) {
    const edited = { streams: [{ ...initial.streams[0], generation_id: id, minimum_generation_id: id, sync_id: id }] };
    const saved = await service.updateConnection(connection.connectionId, { catalog: edited });
    for (const field of ['generation_id', 'minimum_generation_id', 'sync_id']) {
      assert.equal(saved.catalog.streams[0][field], active[field]);
    }
  }
  const saved = await service.updateConnection(connection.connectionId, { configurations: { streams: [{
    name: 'items', syncMode: 'incremental_deduped_history', generationId: 100,
    minimumGenerationId: 100, syncId: 100,
  }] } });
  for (const field of ['generation_id', 'minimum_generation_id', 'sync_id']) {
    assert.equal(saved.catalog.streams[0][field], active[field]);
  }
}

test('SQLite preserves platform generation IDs when a catalog is edited', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try { await exerciseGenerationPreservation(store); } finally { store.close(); }
});

test('SQLite activates only selected refresh generations', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try { await exerciseSelectedActivation(store); } finally { store.close(); }
});

test('SQLite preserves the active generation when a full refresh is cancelled before starting', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try { await exerciseFullRefreshClaim(store); } finally { store.close(); }
});

test('SQLite preserves generations when claimed clear and refresh jobs are cancelled', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try { await exerciseClaims(store); } finally { store.close(); }
});

test('PostgreSQL stages and activates sync, clear, and refresh generations', {
  skip: !process.env.AIRBYTE_TEST_POSTGRES_URL,
}, async () => {
  const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;
  const schema = 'airbyte_gen_claim_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString });
  const pool = new pg.Pool({ connectionString, options: '-c search_path=' + schema });
  let store;
  try {
    await admin.query('CREATE SCHEMA ' + schema);
    store = await PostgresControlPlaneStore.connect({ pool, secretsKey: 'a'.repeat(32) });
    assert.equal(await store.acquireWorkerOwnership('generation-test'), true);
    await exerciseClaims(store);
    await exerciseFullRefreshClaim(store);
    await exerciseSelectedActivation(store);
    await exerciseGenerationPreservation(store);
  } finally {
    await store?.releaseWorkerOwnership('generation-test');
    await store?.close();
    await pool.end();
    try { await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE'); } finally { await admin.end(); }
  }
});

test('clear and refresh activate generations when their destination work begins', async () => {
  for (const type of ['clear', 'refresh']) {
    const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
    try {
      const workspaceId = store.getDefaultWorkspace().workspaceId;
      const source = store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
        configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
      const destination = store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
        configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
      const other = { ...stream, name: 'other' };
      const current = { streams: [stream, other].map((entry) => ({
        ...catalog.streams[0], stream: entry, generation_id: 4, minimum_generation_id: 2,
      })) };
      const connection = store.createConnection({ name: 'Connection', workspaceId, sourceId: source.sourceId,
        destinationId: destination.destinationId, schedule: { scheduleType: 'manual' }, catalog: current });
      const checkpoint = (name) => ({ type: 'STREAM', stream: {
        stream_descriptor: { name }, stream_state: { offset: 1 },
      } });
      store.saveConnectionState(connection.connectionId, [checkpoint('items'), checkpoint('other')]);
      const job = store.createJob(connection.connectionId, type, descriptors, type === 'refresh' ? 'remove_records' : undefined);
      const claimed = store.claimNextJob().job;
      assert.equal(claimed.jobId, job.jobId);
      assert.equal(store.getConnection(connection.connectionId).catalog.streams[0].minimum_generation_id, 2);
      const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' },
        supported_destination_sync_modes: ['append_dedup'] });
      const check = () => ({ status: 'SUCCEEDED' });
      let started = false;
      const checkActivation = () => {
        started = true;
        const active = store.getConnection(connection.connectionId).catalog.streams;
        assert.equal(active[0].minimum_generation_id, 5);
        assert.equal(active[1].minimum_generation_id, 2);
        assert.deepEqual(store.getConnectionState(connection.connectionId), [checkpoint('other')]);
      };
      const sourceActor = { spec, check, discover: () => ({ streams: [stream, other] }),
        async *read(_config, _catalog, states) {
          assert.equal(states, undefined);
          yield { type: 'STATE', state: checkpoint('items') };
        } };
      const destinationActor = { spec, check,
        async clear() { checkActivation(); },
        async *write(_config, _catalog, messages) {
          checkActivation();
          for await (const message of messages) if (message.type === 'STATE') yield message.state;
        } };
      const service = new ControlPlaneService(store, { dataDirectory: '/unused',
        sourceConnectors: { fixture: sourceActor }, destinationConnectors: { fixture: destinationActor } });
      if (type === 'clear') await service.runClear(claimed);
      else await service.runSync(claimed);
      assert.equal(started, true);
      store.activateJobGenerations(job.jobId);
      assert.equal(store.getConnection(connection.connectionId).catalog.streams[0].minimum_generation_id, 5);
      store.releaseJobClaim(job.jobId);
    } finally { store.close(); }
  }
});

test('prepares refresh generations only for selected streams', () => {
  const other = { ...catalog.streams[0], stream: { ...stream, name: 'other' }, sync_mode: 'full_refresh',
    destination_sync_mode: 'overwrite', generation_id: Number.MAX_SAFE_INTEGER, minimum_generation_id: 2, sync_id: 3 };
  const current = { streams: [{ ...catalog.streams[0], generation_id: 4, minimum_generation_id: 2 }, other] };
  const prepared = prepareRefreshCatalog(current, {}, 5, descriptors, 'remove_records');
  assert.deepEqual(prepared.catalog.streams[1], other);
  assert.equal(prepared.generations[streamGenerationKey(other.stream)], undefined);
  assert.equal(prepared.catalog.streams[0].generation_id, 5);
  assert.equal(prepared.catalog.streams[0].minimum_generation_id, 5);
});

test('selected refresh reads and writes only selected streams and preserves other checkpoints', async () => {
  for (const refreshMode of ['remove_records', 'retain_records']) {
    const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
    try {
      const workspaceId = store.getDefaultWorkspace().workspaceId;
      const source = store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
        configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
      const destination = store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
        configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
      const other = { ...stream, namespace: 'other', supported_sync_modes: ['full_refresh'] };
      const current = { streams: [
        { ...catalog.streams[0], generation_id: 4, minimum_generation_id: 2 },
        { stream: other, sync_mode: 'full_refresh', destination_sync_mode: 'overwrite',
          generation_id: 7, minimum_generation_id: 3, sync_id: 6 },
      ] };
      const connection = store.createConnection({ name: 'Connection', workspaceId, sourceId: source.sourceId,
        destinationId: destination.destinationId, schedule: { scheduleType: 'manual' },
        namespaceDefinition: 'source', catalog: current });
      const checkpoint = (namespace, offset) => ({ type: 'STREAM', stream: {
        stream_descriptor: { name: 'items', ...(namespace === undefined ? {} : { namespace }) }, stream_state: { offset },
      } });
      store.saveConnectionState(connection.connectionId, [checkpoint(undefined, 1), checkpoint('other', 9)]);
      const job = store.createJob(connection.connectionId, 'refresh', descriptors, refreshMode);
      const claimed = store.claimNextJob().job;
      assert.equal(claimed.jobId, job.jobId);
      assert.deepEqual(store.getJobCatalog(job.jobId).streams[1], current.streams[1]);
      const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' },
        supported_destination_sync_modes: ['append_dedup', 'overwrite'] });
      const check = () => ({ status: 'SUCCEEDED' });
      const sourceActor = { spec, check, discover: () => ({ streams: [stream, other] }),
        async *read(_config, selected, states) {
          assert.deepEqual(selected.streams.map(({ stream }) => stream.namespace), [undefined]);
          assert.equal(states, undefined);
          yield { type: 'RECORD', record: { stream: 'items', data: { id: 2 }, emitted_at: 1 } };
          yield { type: 'STATE', state: checkpoint(undefined, 2) };
        } };
      const written = [];
      const destinationActor = { spec, check, async *write(_config, selected, messages) {
        assert.deepEqual(selected.streams.map(({ stream }) => stream.namespace), [null]);
        for await (const message of messages) {
          if (message.type === 'RECORD') written.push(message.record.data.id);
          if (message.type === 'STATE') yield message.state;
        }
      } };
      const service = new ControlPlaneService(store, { dataDirectory: '/unused',
        sourceConnectors: { fixture: sourceActor }, destinationConnectors: { fixture: destinationActor } });
      await service.runSync(claimed);
      assert.deepEqual(written, [2]);
      assert.deepEqual(store.getConnectionState(connection.connectionId), [checkpoint('other', 9), checkpoint(undefined, 2)]);
      const otherActive = store.getConnection(connection.connectionId).catalog.streams[1];
      for (const field of ['generation_id', 'minimum_generation_id', 'sync_id']) {
        assert.equal(otherActive[field], current.streams[1][field]);
      }
      await store.cancelJob(job.jobId);
      store.releaseJobClaim(job.jobId);
      const collision = store.createConnection({ name: 'Collision', workspaceId, sourceId: source.sourceId,
        destinationId: destination.destinationId, schedule: { scheduleType: 'manual' }, catalog: current });
      const saved = [checkpoint(undefined, 1), checkpoint('other', 9)];
      store.saveConnectionState(collision.connectionId, saved);
      const blocked = store.createJob(collision.connectionId, 'refresh', descriptors, refreshMode);
      const blockedClaim = store.claimNextJob().job;
      assert.equal(blockedClaim.jobId, blocked.jobId);
      await assert.rejects(service.runSync(blockedClaim), /Multiple source streams map to destination stream/u);
      assert.deepEqual(store.getConnectionState(collision.connectionId), saved);
      store.releaseJobClaim(blocked.jobId);
    } finally { store.close(); }
  }
});

test('discovered full refresh activates its generation only after preflight and state reset', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try {
    const workspaceId = store.getDefaultWorkspace().workspaceId;
    const source = store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
      configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
    const destination = store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
      configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
    const fullStream = { ...stream, supported_sync_modes: ['full_refresh'] };
    const fullCatalog = { streams: [{ stream: fullStream, sync_mode: 'full_refresh',
      destination_sync_mode: 'overwrite', generation_id: 4, minimum_generation_id: 2, sync_id: 4 }] };
    const connection = store.createConnection({ name: 'Connection', workspaceId, sourceId: source.sourceId,
      destinationId: destination.destinationId, schedule: { scheduleType: 'manual' },
      catalog: fullCatalog, sourceCatalog: { streams: [fullStream] },
      configurations: { streams: [{ name: 'items', syncMode: 'full_refresh', destinationSyncMode: 'overwrite' }] } });
    const checkpoint = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { offset: 1 } } };
    store.saveConnectionState(connection.connectionId, [checkpoint]);
    let healthy = false;
    let written = false;
    const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' },
      supported_destination_sync_modes: ['overwrite'] });
    const sourceActor = { spec, check: () => ({ status: healthy ? 'SUCCEEDED' : 'FAILED' }),
      discover: () => ({ streams: [fullStream] }), async *read(_config, _catalog, states) {
        assert.equal(states, undefined);
      } };
    const destinationActor = { spec, check: () => ({ status: 'SUCCEEDED' }),
      async *write(_config, current, messages) {
        written = true;
        assert.equal(current.streams[0].minimum_generation_id, 5);
        assert.equal(store.getConnection(connection.connectionId).catalog.streams[0].minimum_generation_id, 5);
        assert.deepEqual(store.getConnectionState(connection.connectionId), []);
        for await (const _message of messages) {}
      } };
    const service = new ControlPlaneService(store, { dataDirectory: '/unused',
      sourceConnectors: { fixture: sourceActor }, destinationConnectors: { fixture: destinationActor } });
    const job = store.createJob(connection.connectionId);
    const claimed = store.claimNextJob().job;
    assert.equal(claimed.jobId, job.jobId);
    await assert.rejects(service.runSync(claimed), /failed/iu);
    assert.equal(store.getJobCatalog(job.jobId).streams[0].minimum_generation_id, 5);
    assert.equal(store.getConnection(connection.connectionId).catalog.streams[0].minimum_generation_id, 2);
    assert.deepEqual(store.getConnectionState(connection.connectionId), [checkpoint]);
    healthy = true;
    await service.runSync(claimed);
    assert.equal(written, true);
    assert.equal(store.isJobStateResetComplete(job.jobId), true);
    store.releaseJobClaim(job.jobId);
  } finally { store.close(); }
});

test('retaining records preserves the minimum generation established by a removal', () => {
  const removed = prepareRefreshCatalog(catalog, {}, 1, descriptors, 'remove_records');
  const retained = prepareRefreshCatalog(removed.catalog, removed.generations, 2, descriptors, 'retain_records');
  const next = prepareSyncCatalog(retained.catalog, retained.generations, 3);
  const key = streamGenerationKey(stream);
  for (const result of [retained, next]) {
    assert.equal(result.catalog.streams[0].minimum_generation_id, 1);
    assert.equal(result.generations[key].minimumGenerationId, 1);
  }
  assert.equal(retained.catalog.streams[0].generation_id, 2);
  assert.equal(next.catalog.streams[0].generation_id, 2);
});

test('a retain refresh still removes rows below the previously established minimum', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-refresh-generation-'));
  const path = join(directory, 'destination.db');
  const destination = new SqliteDestination();
  async function write(current, ids) {
    async function* messages() {
      for (const id of ids) yield { type: 'RECORD', record: { stream: 'items', data: { id }, emitted_at: 1 } };
    }
    for await (const _state of destination.write({ path }, current, messages())) {}
  }
  try {
    const initial = prepareSyncCatalog(catalog, {}, 1);
    await write(initial.catalog, [1]);
    const removed = prepareRefreshCatalog(initial.catalog, initial.generations, 2, descriptors, 'remove_records');
    await write(removed.catalog, [2]);
    // A stale generation can remain in a destination after an interrupted or external write.
    const db = new Database(path);
    try { db.prepare('INSERT INTO items (id, _airbyte_generation_id) VALUES (?, ?)').run(99, 0); }
    finally { db.close(); }
    const retained = prepareRefreshCatalog(removed.catalog, removed.generations, 3, descriptors, 'retain_records');
    await write(retained.catalog, [3]);
    const result = new Database(path, { readonly: true });
    try {
      assert.deepEqual(result.prepare('SELECT id FROM items ORDER BY id').all().map((row) => row.id), [2, 3]);
    } finally { result.close(); }
  } finally { await rm(directory, { recursive: true, force: true }); }
});
