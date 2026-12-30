import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import pg from 'pg';
import { ConnectionStateStore, migrateLegacyConnectionStates } from '../../dist/control-plane/connection-state.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';
import { PostgresControlPlaneStore } from '../../dist/control-plane/postgres-store.js';
import { importSqliteControlPlaneToPostgres } from '../../dist/control-plane/postgres-import.js';
import { FileStateStore } from '../../dist/state/file-state-store.js';
import { ControlPlaneService } from '../../dist/control-plane/service.js';
import { SqliteDestination } from '../../dist/connectors/sqlite.js';

const key = 'a'.repeat(32);
const state = (offset) => ({ type: 'STREAM',
  stream: { stream_descriptor: { name: 'items' }, stream_state: { offset, token: 'private-checkpoint' } } });

for (const [method, location] of ['clear', 'overwrite'].flatMap((method) => (
  ['catalog', 'configurations'].map((location) => [method, location])
))) {
  test('clearing uses the mapped destination schema with ' + method + ' and ' + location, async () => {
    const store = new SqliteControlPlaneStore(':memory:', key);
    try {
      const workspaceId = store.getDefaultWorkspace().workspaceId;
      const source = store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
        configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
      const destination = store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
        configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
      const mappers = [{ name: 'field-renaming', config: { originalFieldName: 'value', newFieldName: 'label' } }];
      const catalog = { streams: [{ stream: { name: 'items', json_schema: { type: 'object',
        properties: { id: { type: 'string' }, value: { type: 'string' } } }, supported_sync_modes: ['incremental'] },
      sync_mode: 'incremental', destination_sync_mode: 'append',
      ...(location === 'catalog' ? { mappers } : {}) }] };
      const connection = store.createConnection({ name: 'Connection', workspaceId, sourceId: source.sourceId,
        destinationId: destination.destinationId, schedule: { scheduleType: 'manual' }, catalog, prefix: 'raw_',
        ...(location === 'configurations' ? { configurations: { streams: [{ name: 'items', mappers }] } } : {}) });
      let calls = 0;
      const inspect = (received) => {
        calls++;
        const stream = received.streams[0];
        assert.equal(stream.stream.name, 'raw_items');
        assert.deepEqual(stream.stream.json_schema.properties.label, { type: 'string' });
        assert.equal(stream.stream.json_schema.properties.value, undefined);
      };
      const actor = { spec: () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' },
        supported_destination_sync_modes: ['overwrite'] }), check: () => ({ status: 'SUCCEEDED' }) };
      if (method === 'clear') actor.clear = async (_config, received) => inspect(received);
      else actor.write = async function* (_config, received) {
        inspect(received);
        assert.equal(received.streams[0].destination_sync_mode, 'overwrite');
      };
      const service = new ControlPlaneService(store, { dataDirectory: '/unused', destinationConnectors: { fixture: actor } });
      await service.runClear(store.createJob(connection.connectionId, 'clear', [{ name: 'items' }]));
      assert.equal(calls, 1);
    } finally { store.close(); }
  });
}

async function fixture(store) {
  const workspaceId = (await store.getDefaultWorkspace()).workspaceId;
  const source = await store.createSource({ name: 'Source', sourceType: 'sqlite', workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  const destination = await store.createDestination({ name: 'Destination', destinationType: 'sqlite', workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  const connection = await store.createConnection({ name: 'Connection', workspaceId,
    sourceId: source.sourceId, destinationId: destination.destinationId, schedule: { scheduleType: 'manual' } });
  return { connection, source, destination, workspaceId };
}

async function exercise(first, second, directory, rawState) {
  const { connection } = await fixture(first);
  const id = connection.connectionId;
  const legacy = new FileStateStore(join(directory, 'state', id + '.json'));
  await legacy.save([state(1)]);
  await migrateLegacyConnectionStates(first, directory);
  const local = new ConnectionStateStore(first, id, directory);
  const remote = new ConnectionStateStore(second, id, join(directory, 'another-host'));
  assert.deepEqual(await remote.load(), [state(1)]);
  assert.ok(!(await rawState(id)).includes('private-checkpoint'));
  await remote.save([state(2)]);
  assert.deepEqual(await local.load(), [state(2)]);
  assert.deepEqual(await first.initializeConnectionState(id, [state(3)]), [state(2)]);
  await local.save([]);
  await migrateLegacyConnectionStates(first, directory);
  assert.deepEqual(await remote.load(), []);
  assert.equal(await first.deleteConnection(id), 'deleted');
  assert.equal(await second.getConnectionState(id), undefined);
  await assert.rejects(async () => remote.save([state(4)]), /Connection was not found/u);
}

async function exerciseSyncAcrossHosts(first, second, directory) {
  const workspaceId = (await first.getDefaultWorkspace()).workspaceId;
  const source = await first.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
    configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
  const destination = await first.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
    configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
  const stream = { name: 'items', json_schema: { type: 'object', properties: { id: { type: 'integer' } } },
    supported_sync_modes: ['incremental'], source_defined_cursor: true };
  const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
  const connection = await first.createConnection({ name: 'Connection', workspaceId,
    sourceId: source.sourceId, destinationId: destination.destinationId, schedule: { scheduleType: 'manual' }, catalog });
  const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' },
    supported_destination_sync_modes: ['append'] });
  const check = () => ({ status: 'SUCCEEDED' });
  const received = [];
  const sourceActor = {
    spec, check, discover: () => ({ streams: [stream] }),
    async *read(_config, _catalog, states) {
      received.push(states);
      const offset = (states?.[0].stream.stream_state.offset ?? 0) + 1;
      yield { type: 'RECORD', record: { stream: 'items', data: { id: offset }, emitted_at: 1 } };
      yield { type: 'STATE', state: state(offset) };
    },
  };
  const destinationActor = {
    spec, check,
    async *write(_config, _catalog, messages) {
      for await (const message of messages) if (message.type === 'STATE') yield message.state;
    },
  };
  const service = (repository, dataDirectory) => new ControlPlaneService(repository, {
    dataDirectory, sourceConnectors: { fixture: sourceActor }, destinationConnectors: { fixture: destinationActor },
  });
  const jobA = await first.createJob(connection.connectionId);
  const jobB = await second.createJob(connection.connectionId);
  assert.equal((await service(first, join(directory, 'host-a')).runSync(jobA)).recordsCommitted, 1);
  assert.equal((await service(second, join(directory, 'host-b')).runSync(jobB)).recordsCommitted, 1);
  assert.deepEqual(received, [undefined, [state(1)]]);
  assert.deepEqual(await first.getConnectionState(connection.connectionId), [state(2)]);
}

test('recovery resumes initialized append refreshes and restarts replacement refreshes', async () => {
  for (const mode of ['append', 'overwrite']) for (const initialized of [false, true]) {
    const store = new SqliteControlPlaneStore(':memory:', key);
    try {
      const workspaceId = store.getDefaultWorkspace().workspaceId;
      const source = store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
        configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
      const destination = store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
        configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
      const stream = { name: 'items', json_schema: { type: 'object' },
        supported_sync_modes: ['full_refresh'], is_resumable: true };
      const catalog = { streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode: mode }] };
      const connection = store.createConnection({ name: 'Connection', workspaceId,
        sourceId: source.sourceId, destinationId: destination.destinationId,
        schedule: { scheduleType: 'manual' }, catalog });
      const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' },
        supported_destination_sync_modes: ['append', 'overwrite'] });
      const check = () => ({ status: 'SUCCEEDED' });
      const offsets = [];
      const rows = [];
      let interrupted = true;
      const sourceActor = { spec, check, discover: () => ({ streams: [stream] }),
        async *read(_config, _catalog, states) {
          const offset = states?.[0].stream.stream_state.offset ?? 0;
          offsets.push(offset);
          for (let id = offset + 1; id <= 3; id++) {
            yield { type: 'RECORD', record: { stream: 'items', data: { id }, emitted_at: 1 } };
            yield { type: 'STATE', state: state(id) };
            if (interrupted) throw new Error('Worker stopped');
          }
        } };
      const destinationActor = { spec, check, async *write(_config, _catalog, messages) {
        if (mode === 'overwrite') rows.length = 0;
        for await (const message of messages) {
          if (message.type === 'RECORD') rows.push(message.record.data.id);
          if (message.type === 'STATE') yield message.state;
        }
      } };
      const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm',
        sourceConnectors: { fixture: sourceActor }, destinationConnectors: { fixture: destinationActor } });
      store.createJob(connection.connectionId);
      const original = store.claimNextJob().job;
      store.startJobAttempt(original.jobId, 1);
      if (initialized) {
        await assert.rejects(service.runSync(original, undefined, 1), /Worker stopped/u);
      } else {
        await store.saveConnectionState(connection.connectionId, [state(2)]);
      }
      assert.equal(store.isJobStateResetComplete(original.jobId), initialized);
      const queued = store.createJob(connection.connectionId);
      await new Promise((resolve) => setTimeout(resolve, 5));
      store.recoverRunningJobs();
      const recovery = store.claimNextJob().job;
      assert.equal(recovery.triggeredBy, 'recovery');
      assert.notEqual(recovery.jobId, queued.jobId);
      assert.equal(store.isJobStateResetComplete(recovery.jobId), initialized);
      interrupted = false;
      store.startJobAttempt(recovery.jobId, 1);
      await service.runSync(recovery, undefined, 1);
      assert.equal(store.isJobStateResetComplete(recovery.jobId), true);
      assert.deepEqual(offsets, !initialized ? [0] : mode === 'append' ? [0, 1] : [0, 0]);
      assert.deepEqual(rows, [1, 2, 3]);
    } finally { store.close(); }
  }
});

test('SQLite shares encrypted checkpoints and migrates legacy files', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-state-test-'));
  const path = join(directory, 'metadata.db');
  const first = new SqliteControlPlaneStore(path, key);
  const second = new SqliteControlPlaneStore(path, key);
  const raw = new Database(path, { readonly: true });
  try {
    await exercise(first, second, directory, (id) =>
      raw.prepare('SELECT state_json FROM connection_states WHERE connection_id = ?').get(id).state_json);
    const { connection, source } = await fixture(first);
    await first.saveConnectionState(connection.connectionId, [state(5)]);
    assert.equal((await first.deleteSource(source.sourceId)).status, 'deleted');
    assert.equal(await second.getConnectionState(connection.connectionId), undefined);
  } finally {
    raw.close(); second.close(); first.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test('clearing selected streams preserves shared checkpoints and destination data', async () => {
  const store = new SqliteControlPlaneStore(':memory:', key);
  try {
    const workspaceId = store.getDefaultWorkspace().workspaceId;
    const source = store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
      configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
    const target = store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
      configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
    const streams = ['items', 'other'].map((name) => ({ stream: { name, json_schema: { type: 'object' },
      supported_sync_modes: ['incremental'], source_defined_cursor: true },
    sync_mode: 'incremental', destination_sync_mode: 'append' }));
    const connection = store.createConnection({ name: 'Connection', workspaceId, sourceId: source.sourceId,
      destinationId: target.destinationId, schedule: { scheduleType: 'manual' }, catalog: { streams } });
    const global = { type: 'GLOBAL', global: { shared_state: { cursor: 10 }, stream_states: streams.map(({ stream }) => ({
      stream_descriptor: { name: stream.name }, stream_state: { offset: 2 },
    })) } };
    let cleared = 0;
    const destination = {
      spec: () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' } }),
      check: () => ({ status: 'SUCCEEDED' }),
      clear: async () => { cleared += 1; },
    };
    const service = new ControlPlaneService(store, { dataDirectory: '/unused', destinationConnectors: { fixture: destination } });
    await store.saveConnectionState(connection.connectionId, [global]);
    const partial = await store.createJob(connection.connectionId, 'clear', [{ name: 'items' }]);
    await assert.rejects(service.runClear(partial), /shared GLOBAL state/u);
    assert.equal(cleared, 0);
    assert.deepEqual(await store.getConnectionState(connection.connectionId), [global]);
    const all = await store.createJob(connection.connectionId, 'clear');
    await service.runClear(all);
    assert.equal(cleared, 1);
    assert.deepEqual(await store.getConnectionState(connection.connectionId), []);
  } finally { store.close(); }
});

test('selected clears protect destinations shared with other streams', async () => {
  const store = new SqliteControlPlaneStore(':memory:', key);
  try {
    const workspaceId = store.getDefaultWorkspace().workspaceId;
    const source = store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
      configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
    const target = store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
      configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
    const descriptors = [{ name: 'items', namespace: 'sales' }, { name: 'items', namespace: 'finance' }, { name: 'safe' }];
    const streams = descriptors.map((descriptor) => ({ stream: { ...descriptor, json_schema: { type: 'object' },
      supported_sync_modes: ['incremental'], source_defined_cursor: true },
    sync_mode: 'incremental', destination_sync_mode: 'append' }));
    const connection = store.createConnection({ name: 'Connection', workspaceId, sourceId: source.sourceId,
      destinationId: target.destinationId, schedule: { scheduleType: 'manual' }, catalog: { streams } });
    const saved = descriptors.map((descriptor) => ({ type: 'STREAM', stream: {
      stream_descriptor: descriptor, stream_state: { offset: 1 },
    } }));
    store.saveConnectionState(connection.connectionId, saved);
    const cleared = [];
    const destination = { spec: () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' } }),
      check: () => ({ status: 'SUCCEEDED' }), async clear(_config, catalog) {
        cleared.push(...catalog.streams.map(({ stream }) => stream.name));
      } };
    const service = new ControlPlaneService(store, { dataDirectory: '/unused', destinationConnectors: { fixture: destination } });
    for (const descriptor of descriptors.slice(0, 2)) {
      const job = store.createJob(connection.connectionId, 'clear', [descriptor]);
      await assert.rejects(service.runClear(job), /Multiple source streams map to destination stream items/u);
      assert.deepEqual(store.getConnectionState(connection.connectionId), saved);
    }
    assert.deepEqual(cleared, []);
    const safe = store.createJob(connection.connectionId, 'clear', [descriptors[2]]);
    await service.runClear(safe);
    assert.deepEqual(cleared, ['safe']);
    assert.deepEqual(store.getConnectionState(connection.connectionId), saved.slice(0, 2));
  } finally { store.close(); }
});

test('selected clears preserve SQLite tables whose identifiers differ only by case', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-clear-case-'));
  const path = join(directory, 'destination.db');
  const store = new SqliteControlPlaneStore(':memory:', key);
  const db = new Database(path);
  try {
    db.exec('CREATE TABLE Items (id INTEGER); INSERT INTO Items VALUES (1)');
    const workspaceId = store.getDefaultWorkspace().workspaceId;
    const source = store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
      configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
    const target = store.createDestination({ name: 'Destination', destinationType: 'sqlite', workspaceId,
      configuration: { path }, connector: { kind: 'registered', name: 'sqlite-fixture' } });
    const streams = ['Items', 'items'].map((name) => ({ stream: { name, json_schema: { type: 'object' },
      supported_sync_modes: ['incremental'], source_defined_cursor: true },
    sync_mode: 'incremental', destination_sync_mode: 'append' }));
    const connection = store.createConnection({ name: 'Connection', workspaceId, sourceId: source.sourceId,
      destinationId: target.destinationId, schedule: { scheduleType: 'manual' }, catalog: { streams } });
    const service = new ControlPlaneService(store, { dataDirectory: directory,
      destinationConnectors: { 'sqlite-fixture': new SqliteDestination() } });
    const job = store.createJob(connection.connectionId, 'clear', [{ name: 'Items' }]);
    await assert.rejects(service.runClear(job), /Multiple source streams map to destination stream/u);
    assert.deepEqual(db.prepare('SELECT id FROM Items').all(), [{ id: 1 }]);
  } finally { db.close(); store.close(); await rm(directory, { recursive: true, force: true }); }
});

test('clear persists selected checkpoint resets before destination changes', async () => {
  const store = new SqliteControlPlaneStore(':memory:', key);
  try {
    const workspaceId = store.getDefaultWorkspace().workspaceId;
    const source = store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
      configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
    const destination = store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
      configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
    const streams = ['items', 'other'].map((name) => ({ stream: { name, json_schema: { type: 'object' },
      supported_sync_modes: ['incremental'], source_defined_cursor: true },
    sync_mode: 'incremental', destination_sync_mode: 'append' }));
    const connection = store.createConnection({ name: 'Connection', workspaceId, sourceId: source.sourceId,
      destinationId: destination.destinationId, schedule: { scheduleType: 'manual' }, catalog: { streams } });
    const other = { ...state(9), stream: { ...state(9).stream, stream_descriptor: { name: 'other' } } };
    await store.saveConnectionState(connection.connectionId, [state(5), other]);
    let clearCalls = 0;
    const actor = {
      spec: () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' } }),
      check: () => ({ status: 'SUCCEEDED' }),
      clear: async () => {
        clearCalls += 1;
        assert.deepEqual(await store.getConnectionState(connection.connectionId), [other]);
        if (clearCalls === 1) throw new Error('destination stopped');
      },
    };
    const service = new ControlPlaneService(store, { dataDirectory: '/unused', destinationConnectors: { fixture: actor } });
    const job = await store.createJob(connection.connectionId, 'clear', [{ name: 'items' }]);
    await assert.rejects(service.runClear(job), /destination stopped/u);
    assert.deepEqual(await store.getConnectionState(connection.connectionId), [other]);
    await service.runClear(job);
    assert.equal(clearCalls, 2);

    const save = store.saveConnectionState.bind(store);
    store.saveConnectionState = () => { throw new Error('state unavailable'); };
    await assert.rejects(service.runClear(job), /state unavailable/u);
    assert.equal(clearCalls, 2);
    store.saveConnectionState = save;
  } finally { store.close(); }
});

test('clearing every configured stream preserves deselected checkpoints', async () => {
  const store = new SqliteControlPlaneStore(':memory:', key);
  try {
    const workspaceId = store.getDefaultWorkspace().workspaceId;
    const source = store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
      configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
    const target = store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
      configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
    const stream = { name: 'items', json_schema: { type: 'object' }, supported_sync_modes: ['incremental'],
      source_defined_cursor: true };
    const connection = store.createConnection({ name: 'Connection', workspaceId, sourceId: source.sourceId,
      destinationId: target.destinationId, schedule: { scheduleType: 'manual' },
      catalog: { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] } });
    const other = { type: 'STREAM', stream: { stream_descriptor: { name: 'other' }, stream_state: { offset: 9 } } };
    store.saveConnectionState(connection.connectionId, [state(5), other]);
    let cleared = 0;
    const destination = { spec: () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' } }),
      check: () => ({ status: 'SUCCEEDED' }), clear: async () => { cleared++; } };
    const service = new ControlPlaneService(store, { dataDirectory: '/unused', destinationConnectors: { fixture: destination } });
    const selected = store.createJob(connection.connectionId, 'clear', [{ name: 'items' }]);
    await service.runClear(selected);
    assert.equal(cleared, 1);
    assert.deepEqual(store.getConnectionState(connection.connectionId), [other]);
  } finally { store.close(); }
});

test('PostgreSQL shares encrypted checkpoints across independent stores', {
  skip: !process.env.AIRBYTE_TEST_POSTGRES_URL,
}, async () => {
  const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;
  const schema = 'airbyte_state_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString });
  const poolA = new pg.Pool({ connectionString, options: '-c search_path=' + schema });
  const poolB = new pg.Pool({ connectionString, options: '-c search_path=' + schema });
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-state-test-'));
  let first, second;
  try {
    await admin.query('CREATE SCHEMA ' + schema);
    first = await PostgresControlPlaneStore.connect({ pool: poolA, secretsKey: key });
    const existing = await fixture(first);
    await poolA.query('DROP TABLE connection_states');
    await poolA.query('DELETE FROM airbyte_typescript_schema_migrations WHERE version = 3');
    second = await PostgresControlPlaneStore.connect({ pool: poolB, secretsKey: key });
    assert.ok(await second.getConnection(existing.connection.connectionId));
    await second.saveConnectionState(existing.connection.connectionId, [state(0)]);
    assert.deepEqual(await first.getConnectionState(existing.connection.connectionId), [state(0)]);
    await exercise(first, second, directory, async (id) =>
      (await poolA.query('SELECT state_json FROM connection_states WHERE connection_id = $1', [id])).rows[0].state_json);
    await exerciseSyncAcrossHosts(first, second, directory);
    const { connection, source } = await fixture(first);
    await first.saveConnectionState(connection.connectionId, [state(5)]);
    assert.equal((await first.deleteSource(source.sourceId)).status, 'deleted');
    assert.equal(await second.getConnectionState(connection.connectionId), undefined);
  } finally {
    await first?.close(); await second?.close(); await poolA.end(); await poolB.end();
    try { await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE'); } finally { await admin.end(); }
    await rm(directory, { recursive: true, force: true });
  }
});

test('PostgreSQL recovers an interrupted job before later queued jobs', {
  skip: !process.env.AIRBYTE_TEST_POSTGRES_URL,
}, async () => {
  const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;
  const schema = 'airbyte_recovery_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString });
  const pool = new pg.Pool({ connectionString, options: '-c search_path=' + schema });
  let store;
  try {
    await admin.query('CREATE SCHEMA ' + schema);
    store = await PostgresControlPlaneStore.connect({ pool, secretsKey: key });
    assert.equal(await store.acquireWorkerOwnership('recovery-test'), true);
    const { connection } = await fixture(store);
    const original = await store.createJob(connection.connectionId);
    assert.equal((await store.claimNextJob()).job.jobId, original.jobId);
    await store.startJobAttempt(original.jobId, 1);
    await store.markJobStateResetComplete(original.jobId);
    const queued = await store.createJob(connection.connectionId);
    await store.releaseJobClaim(original.jobId);
    await store.recoverRunningJobs();
    const recovery = (await store.claimNextJob()).job;
    assert.equal(recovery.triggeredBy, 'recovery');
    assert.notEqual(recovery.jobId, queued.jobId);
    assert.equal(await store.isJobStateResetComplete(recovery.jobId), true);
    await store.releaseJobClaim(recovery.jobId);
  } finally {
    await store?.releaseWorkerOwnership('recovery-test');
    await store?.close(); await pool.end();
    try { await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE'); } finally { await admin.end(); }
  }
});

for (const legacy of [false, true]) test(legacy
  ? 'SQLite import accepts metadata created before checkpoint storage'
  : 'SQLite import preserves encrypted checkpoints', {
  skip: !process.env.AIRBYTE_TEST_POSTGRES_URL,
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-state-import-'));
  const path = join(directory, 'metadata.db');
  const store = new SqliteControlPlaneStore(path, key);
  const { connection } = await fixture(store);
  if (!legacy) await store.saveConnectionState(connection.connectionId, [state(7)]);
  store.close();
  if (legacy) {
    const database = new Database(path);
    database.exec('DROP TABLE connection_states');
    database.close();
  }
  const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;
  const schema = 'airbyte_state_import_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString });
  const pool = new pg.Pool({ connectionString, options: '-c search_path=' + schema });
  let imported;
  try {
    await admin.query('CREATE SCHEMA ' + schema);
    const result = await importSqliteControlPlaneToPostgres(path, pool);
    assert.equal(result.rowsByTable.connection_states, legacy ? 0 : 1);
    imported = await PostgresControlPlaneStore.connect({ pool, secretsKey: key });
    assert.deepEqual(await imported.getConnectionState(connection.connectionId), legacy ? undefined : [state(7)]);
  } finally {
    await imported?.close(); await pool.end();
    try { await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE'); } finally { await admin.end(); }
    await rm(directory, { recursive: true, force: true });
  }
});

test('PostgreSQL import coordinates workers within its own schema', {
  skip: !process.env.AIRBYTE_TEST_POSTGRES_URL,
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-schema-lock-'));
  const path = join(directory, 'metadata.db');
  const sqlite = new SqliteControlPlaneStore(path, key);
  await fixture(sqlite);
  sqlite.close();
  const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;
  const suffix = randomUUID().replaceAll('-', '');
  const schemaA = 'airbyte_lock_a_' + suffix;
  const schemaB = 'airbyte_lock_b_' + suffix;
  const admin = new pg.Pool({ connectionString });
  const poolA = new pg.Pool({ connectionString, options: '-c search_path=' + schemaA });
  const poolB = new pg.Pool({ connectionString, options: '-c search_path=' + schemaB });
  let worker;
  try {
    await admin.query('CREATE SCHEMA ' + schemaA);
    await admin.query('CREATE SCHEMA ' + schemaB);
    worker = await PostgresControlPlaneStore.connect({ pool: poolA, secretsKey: key });
    assert.equal(await worker.acquireWorkerOwnership('schema-test'), true);
    await assert.rejects(importSqliteControlPlaneToPostgres(path, poolA), /Stop the PostgreSQL/u);
    const result = await importSqliteControlPlaneToPostgres(path, poolB);
    assert.equal(result.rowsByTable.connections, 1);
  } finally {
    await worker?.releaseWorkerOwnership('schema-test');
    await worker?.close();
    await poolA.end(); await poolB.end();
    try {
      await admin.query('DROP SCHEMA IF EXISTS ' + schemaA + ' CASCADE');
      await admin.query('DROP SCHEMA IF EXISTS ' + schemaB + ' CASCADE');
    } finally { await admin.end(); }
    await rm(directory, { recursive: true, force: true });
  }
});
