import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import { PostgresControlPlaneStore } from '../../dist/control-plane/postgres-store.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';

async function connection(store, workspaceId) {
  const source = await store.createSource({ name: 'Source', sourceType: 'sqlite', workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  const destination = await store.createDestination({ name: 'Destination', destinationType: 'sqlite', workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  return await store.createConnection({ name: 'Connection', workspaceId, sourceId: source.sourceId,
    destinationId: destination.destinationId, schedule: { scheduleType: 'manual' } });
}

for (const backend of ['SQLite', 'PostgreSQL']) test(backend + ' filters and orders job history', {
  skip: backend === 'PostgreSQL' && !process.env.AIRBYTE_TEST_POSTGRES_URL,
}, async (t) => {
  let store;
  if (backend === 'PostgreSQL') {
    const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;
    const schema = 'airbyte_filter_' + randomUUID().replaceAll('-', '');
    const admin = new pg.Pool({ connectionString });
    const pool = new pg.Pool({ connectionString, options: '-c search_path=' + schema });
    t.after(async () => {
      try {
        if (store) await store.close();
        else await pool.end();
        await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE');
      } finally { await admin.end(); }
    });
    await admin.query('CREATE SCHEMA ' + schema);
    store = await PostgresControlPlaneStore.connect({ pool, closePool: true, secretsKey: 'a'.repeat(32) });
  } else {
    store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
    t.after(() => store.close());
  }
  const firstWorkspace = (await store.getDefaultWorkspace()).workspaceId;
  const secondWorkspace = (await store.createWorkspace('Other')).workspaceId;
  const first = await connection(store, firstWorkspace);
  const second = await connection(store, secondWorkspace);
  const sync = await store.createJob(first.connectionId, 'sync');
  await delay(15);
  const reset = await store.createJob(first.connectionId, 'reset');
  await delay(15);
  const clear = await store.createJob(second.connectionId, 'clear');
  await delay(15);
  assert.equal(await store.cancelQueuedJob(clear.jobId), true);
  const cancelled = await store.getJob(clear.jobId);
  const ids = async (filter) => (await store.listJobs(filter, 10, 0)).data.map((job) => job.jobId);
  assert.deepEqual(await ids({ jobType: 'reset', orderBy: { field: 'createdAt', direction: 'ASC' } }), [reset.jobId, clear.jobId]);
  assert.deepEqual(await ids({ workspaceIds: [firstWorkspace], status: 'pending',
    orderBy: { field: 'updatedAt', direction: 'ASC' } }), [sync.jobId, reset.jobId]);
  assert.deepEqual(await ids({ connectionId: first.connectionId, workspaceIds: [secondWorkspace], jobType: 'sync' }), [sync.jobId]);
  assert.deepEqual(await ids({ createdAtStart: reset.createdAt, createdAtEnd: clear.createdAt,
    updatedAtStart: cancelled.updatedAt, updatedAtEnd: cancelled.updatedAt, status: 'cancelled' }), [clear.jobId]);
  assert.deepEqual(await ids({ workspaceIds: [secondWorkspace], status: 'pending' }), []);
  const page = await store.listJobs({ orderBy: { field: 'createdAt', direction: 'ASC' } }, 1, 1);
  assert.equal(page.total, 3);
  assert.equal(page.data[0].jobId, reset.jobId);
});
