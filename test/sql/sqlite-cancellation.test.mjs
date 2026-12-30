import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';
import { SyncJobRunner } from '../../dist/control-plane/job-runner.js';

const testTimeoutMs = 30_000;
const statusTimeoutMs = 15_000;

async function connectionFor(store) {
  const workspaceId = store.getDefaultWorkspace().workspaceId;
  const source = store.createSource({ name: 'Source', sourceType: 'sqlite', workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  const destination = store.createDestination({ name: 'Destination', destinationType: 'sqlite', workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  return store.createConnection({ name: 'Connection', workspaceId, sourceId: source.sourceId,
    destinationId: destination.destinationId, schedule: { scheduleType: 'manual' } });
}

async function waitForStatus(store, jobId, status) {
  const deadline = Date.now() + statusTimeoutMs;
  while (Date.now() < deadline) {
    const job = store.getJob(jobId);
    if (job.status === status) return job;
    await delay(20);
  }
  throw new Error(`Job did not reach ${status}`);
}

test('SQLite recovers requested cancellations without queuing another job', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try {
    store.acquireWorkerOwnership('recovery-test');
    const connection = await connectionFor(store);
    const job = store.createJob(connection.connectionId);
    store.claimNextJob();
    store.startJobAttempt(job.jobId, 1);
    assert.equal(store.requestJobCancellation(job.jobId), true);
    assert.deepEqual(store.getRequestedCancellationJobIds([job.jobId]), [job.jobId]);
    store.recoverOrphanedJobs();
    assert.equal(store.getJob(job.jobId).status, 'running');
    store.releaseJobClaim(job.jobId);
    store.recoverOrphanedJobs();
    assert.equal(store.getJob(job.jobId).status, 'cancelled');
    assert.equal(store.listJobAttempts(job.jobId)[0].status, 'cancelled');
    assert.equal(store.claimNextJob(), undefined);

    const unstarted = store.createJob(connection.connectionId);
    const claim = store.claimNextJob();
    store.requestJobCancellation(unstarted.jobId);
    store.returnUnstartedJob(claim);
    store.releaseJobClaim(unstarted.jobId);
    assert.equal(store.getJob(unstarted.jobId).status, 'cancelled');
    assert.equal(store.claimNextJob(), undefined);
  } finally { store.releaseWorkerOwnership('recovery-test'); store.close(); }
});

test('SQLite workers observe cancellation requested through a separate store', { timeout: testTimeoutMs }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-cancel-'));
  const path = join(directory, 'control.sqlite');
  const workerStore = new SqliteControlPlaneStore(path, 'a'.repeat(32));
  const apiStore = new SqliteControlPlaneStore(path, 'a'.repeat(32));
  let started;
  const ready = new Promise((resolve) => { started = resolve; });
  const runner = new SyncJobRunner(workerStore, {
    async runSync(_job, signal) {
      started();
      await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
      throw signal.reason;
    },
  }, 1);
  const api = new SyncJobRunner(apiStore, {}, 1);
  try {
    const connection = await connectionFor(workerStore);
    const job = workerStore.createJob(connection.connectionId);
    await runner.start();
    await ready;
    await api.cancelJob(job.jobId);
    await waitForStatus(workerStore, job.jobId, 'cancelled');
    assert.equal(workerStore.listJobAttempts(job.jobId)[0].status, 'cancelled');
  } finally {
    await runner.close();
    workerStore.close();
    apiStore.close();
    await rm(directory, { recursive: true, force: true });
  }
});

for (const mode of ['local', 'remote']) test(`cancellation returns while a ${mode} connector is still stopping`, {
  timeout: testTimeoutMs,
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-cancel-pending-'));
  const path = join(directory, 'control.sqlite');
  const workerStore = new SqliteControlPlaneStore(path, 'a'.repeat(32));
  const apiStore = new SqliteControlPlaneStore(path, 'a'.repeat(32));
  let started;
  let release;
  const ready = new Promise((resolve) => { started = resolve; });
  const stopping = new Promise((resolve) => { release = resolve; });
  const runner = new SyncJobRunner(workerStore, { async runSync(_job, signal) {
    started();
    await stopping;
    if (signal.aborted) throw signal.reason;
    throw new Error('Fixture stopped without cancellation');
  } }, 1);
  const api = mode === 'local' ? runner : new SyncJobRunner(apiStore, {}, 1);
  let cancelling;
  try {
    const connection = await connectionFor(workerStore);
    const job = workerStore.createJob(connection.connectionId);
    await runner.start();
    await ready;
    cancelling = api.cancelJob(job.jobId);
    const response = await Promise.race([cancelling, delay(1000, undefined, { ref: false })]);
    assert.ok(response, 'Cancellation should return while the connector is stopping');
    assert.equal(response.status, 'running');
    assert.ok(response.cancelRequestedAt);
    assert.equal(apiStore.getJob(job.jobId).cancelRequestedAt, response.cancelRequestedAt);
    release();
    await waitForStatus(workerStore, job.jobId, 'cancelled');
    assert.equal(workerStore.listJobAttempts(job.jobId)[0].status, 'cancelled');
  } finally {
    release();
    await cancelling?.catch(() => undefined);
    await runner.close();
    workerStore.close();
    apiStore.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test('a cancellation requested during attempt startup prevents the connector from starting', { timeout: testTimeoutMs }, async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  let starting;
  let resume;
  const entered = new Promise((resolve) => { starting = resolve; });
  const gate = new Promise((resolve) => { resume = resolve; });
  const startAttempt = store.startJobAttempt.bind(store);
  store.startJobAttempt = async (...args) => {
    starting();
    await gate;
    return startAttempt(...args);
  };
  let invoked = false;
  const runner = new SyncJobRunner(store, { async runSync() {
    invoked = true;
    throw new Error('Connector started after cancellation');
  } }, 1);
  const api = new SyncJobRunner(store, {}, 1);
  try {
    const connection = await connectionFor(store);
    const job = store.createJob(connection.connectionId);
    await runner.start();
    await entered;
    const requested = await api.cancelJob(job.jobId);
    assert.ok(requested.cancelRequestedAt);
    resume();
    await waitForStatus(store, job.jobId, 'cancelled');
    assert.equal(invoked, false);
  } finally {
    resume();
    await runner.close();
    store.close();
  }
});
