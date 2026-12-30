import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import pg from 'pg';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';
import { PostgresControlPlaneStore } from '../../dist/control-plane/postgres-store.js';
import {
  ConnectionDependencyUnavailableError, ConnectionUnavailableError, ConnectionWorkspaceConflictError, WorkspaceUnavailableError,
} from '../../dist/control-plane/repository-errors.js';
import { ControlPlaneError, ControlPlaneService } from '../../dist/control-plane/service.js';

async function connectionFixture(store, workspaceId = undefined) {
  workspaceId ??= (await store.getDefaultWorkspace()).workspaceId;
  const source = await store.createSource({ name: 'Source', sourceType: 'sqlite', workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  const destination = await store.createDestination({ name: 'Destination', destinationType: 'sqlite', workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  const connection = await store.createConnection({ name: 'Connection', workspaceId,
    sourceId: source.sourceId, destinationId: destination.destinationId, schedule: { scheduleType: 'manual' } });
  return { connection, source, destination, workspaceId };
}

async function exercise(first, second) {
  const { connection } = await connectionFixture(first);
  const id = connection.connectionId;
  const enqueue = first.createJob.bind(first);
  first.createJob = async (...args) => {
    assert.equal(await second.deleteConnection(id), 'deleted');
    return enqueue(...args);
  };
  const service = new ControlPlaneService(first, { dataDirectory: '.' });
  try {
    await assert.rejects(service.createJob({ connectionId: id }), (error) =>
      error instanceof ControlPlaneError && error.statusCode === 404);
  } finally {
    first.createJob = enqueue;
  }
  assert.equal((await first.listJobs({ connectionId: id }, 10, 0)).data.length, 0);
  for (const type of ['sync', 'clear', 'reset', 'refresh']) {
    await assert.rejects(async () => first.createJob(id, type), ConnectionUnavailableError);
  }
  await assert.rejects(async () => first.createJob(randomUUID()), ConnectionUnavailableError);

  const queued = await connectionFixture(first);
  const job = await first.createJob(queued.connection.connectionId);
  assert.equal(await second.deleteConnection(queued.connection.connectionId), 'busy');
  assert.equal((await second.getJob(job.jobId)).status, 'pending');

  const actor = await connectionFixture(first);
  assert.equal((await second.deleteSource(actor.source.sourceId)).status, 'deleted');
  await assert.rejects(async () => first.createJob(actor.connection.connectionId), ConnectionUnavailableError);

  for (let i = 0; i < 8; i++) {
    const current = (await connectionFixture(first)).connection.connectionId;
    const [created, deleted] = await Promise.allSettled([
      Promise.resolve().then(() => first.createJob(current)),
      Promise.resolve().then(() => second.deleteConnection(current)),
    ]);
    assert.equal(deleted.status, 'fulfilled');
    if (created.status === 'fulfilled') {
      assert.equal(deleted.value, 'busy');
      assert.ok(await second.getConnection(current));
    } else {
      assert.ok(created.reason instanceof ConnectionUnavailableError);
      assert.equal(deleted.value, 'deleted');
      assert.equal((await first.listJobs({ connectionId: current }, 10, 0)).data.length, 0);
    }
  }

  for (const dependency of ['Source', 'Destination']) {
    const fixture = await connectionFixture(first);
    const create = first.createConnection.bind(first);
    first.createConnection = async (input) => {
      const deletion = dependency === 'Source'
        ? await second.deleteSource(fixture.source.sourceId)
        : await second.deleteDestination(fixture.destination.destinationId);
      assert.equal(deletion.status, 'deleted');
      return create(input);
    };
    try {
      await assert.rejects(service.createConnection({
        sourceId: fixture.source.sourceId, destinationId: fixture.destination.destinationId, catalog: { streams: [] },
      }), (error) => error instanceof ControlPlaneError && error.statusCode === 404);
    } finally {
      first.createConnection = create;
    }
  }

  const fixture = await connectionFixture(first);
  const moving = await first.createSource({ name: 'Moving', sourceType: 'sqlite', workspaceId: fixture.workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  const other = await first.createWorkspace('Other');
  const input = { name: 'New', workspaceId: fixture.workspaceId, sourceId: moving.sourceId,
    destinationId: fixture.destination.destinationId, schedule: { scheduleType: 'manual' } };
  await second.updateSource({ ...moving, workspaceId: other.workspaceId });
  await assert.rejects(async () => first.createConnection(input), ConnectionWorkspaceConflictError);
  await assert.rejects(async () => first.createConnection({ ...input, sourceId: randomUUID() }),
    ConnectionDependencyUnavailableError);

  const movingAgain = await first.createSource({ name: 'Moving again', sourceType: 'sqlite', workspaceId: fixture.workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  const create = first.createConnection.bind(first);
  first.createConnection = async (connection) => {
    await second.updateSource({ ...movingAgain, workspaceId: other.workspaceId });
    return create(connection);
  };
  try {
    await assert.rejects(service.createConnection({ sourceId: movingAgain.sourceId,
      destinationId: fixture.destination.destinationId, catalog: { streams: [] } }),
    (error) => error instanceof ControlPlaneError && error.statusCode === 409);
  } finally {
    first.createConnection = create;
  }

  const isolated = await first.createWorkspace('Deleting');
  const disposable = await connectionFixture(first, isolated.workspaceId);
  const [created, deleted] = await Promise.allSettled([
    Promise.resolve().then(() => first.createJob(disposable.connection.connectionId)),
    Promise.resolve().then(() => second.deleteWorkspace(isolated.workspaceId)),
  ]);
  assert.equal(deleted.status, 'fulfilled');
  if (created.status === 'fulfilled') {
    assert.equal(deleted.value.status, 'busy');
    assert.equal(await first.cancelQueuedJob(created.value.jobId), true);
    assert.equal((await second.deleteWorkspace(isolated.workspaceId)).status, 'deleted');
  }
  else {
    assert.ok(created.reason instanceof ConnectionUnavailableError);
    assert.equal(deleted.value.status, 'deleted');
  }
  await assert.rejects(async () => first.createSource({ name: 'Late source', sourceType: 'sqlite',
    workspaceId: isolated.workspaceId, configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } }),
  WorkspaceUnavailableError);
  await assert.rejects(async () => first.createDestination({ name: 'Late destination', destinationType: 'sqlite',
    workspaceId: isolated.workspaceId, configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } }),
  WorkspaceUnavailableError);
  await assert.rejects(async () => first.updateSource({ ...moving, workspaceId: isolated.workspaceId }),
    WorkspaceUnavailableError);

  for (const kind of ['Source', 'Destination']) {
    const workspace = await first.createWorkspace('Deleting ' + kind);
    const method = 'create' + kind;
    const create = first[method].bind(first);
    first[method] = async (value) => {
      assert.equal((await second.deleteWorkspace(workspace.workspaceId)).status, 'deleted');
      return create(value);
    };
    try {
      await assert.rejects(service[method]({ name: kind, workspaceId: workspace.workspaceId,
        [kind.toLowerCase() + 'Type']: 'sqlite', configuration: {} }),
      (error) => error instanceof ControlPlaneError && error.statusCode === 404);
    } finally {
      first[method] = create;
    }
  }

  for (let i = 0; i < 4; i++) {
    const workspace = await first.createWorkspace('Concurrent deletion');
    const disposable = await connectionFixture(first, workspace.workspaceId);
    const [actor, workspaceResult] = await Promise.all([
      first.deleteSource(disposable.source.sourceId),
      second.deleteWorkspace(workspace.workspaceId),
    ]);
    assert.ok(['deleted', 'missing'].includes(actor.status));
    assert.equal(workspaceResult.status, 'deleted');
    const one = await first.createWorkspace('First');
    const two = await first.createWorkspace('Second');
    const results = await Promise.all([first.deleteWorkspace(one.workspaceId), second.deleteWorkspace(two.workspaceId)]);
    assert.deepEqual(results.map((result) => result.status), ['deleted', 'deleted']);
  }
}

test('SQLite serializes job admission with connection deletion', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-admission-'));
  const path = join(directory, 'store.db');
  const first = new SqliteControlPlaneStore(path, 'a'.repeat(32));
  const second = new SqliteControlPlaneStore(path, 'a'.repeat(32));
  try { await exercise(first, second); } finally {
    second.close();
    first.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test('PostgreSQL serializes job admission with connection deletion', {
  skip: !process.env.AIRBYTE_TEST_POSTGRES_URL,
}, async () => {
  const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;
  const schema = 'airbyte_admission_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString });
  const pool = new pg.Pool({ connectionString, options: '-c search_path=' + schema });
  let first;
  let second;
  try {
    await admin.query('CREATE SCHEMA ' + schema);
    first = await PostgresControlPlaneStore.connect({ pool, secretsKey: 'a'.repeat(32) });
    second = await PostgresControlPlaneStore.connect({ pool, secretsKey: 'a'.repeat(32) });
    await exercise(first, second);
  } finally {
    await second?.close();
    await first?.close();
    await pool.end();
    try { await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE'); } finally { await admin.end(); }
  }
});
