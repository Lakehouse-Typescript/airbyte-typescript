import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import { SyncJobRunner } from '../../dist/control-plane/job-runner.js';
import { workerOwnershipLostMessage, workerStoppedMessage } from '../../dist/control-plane/job-retry.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';
import { PostgresControlPlaneStore } from '../../dist/control-plane/postgres-store.js';

const emptyProgress = { recordsRead: 0, recordsPassedToDestination: 0, recordsCommitted: 0,
  recordsRejected: 0, checkpointsCommitted: 0 };

async function exercise(store) {
  assert.equal(await store.acquireWorkerOwnership('recovery-test'), true);
  const workspaceId = (await store.getDefaultWorkspace()).workspaceId;
  const source = await store.createSource({ name: 'Source', sourceType: 'sqlite', workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  const destination = await store.createDestination({ name: 'Destination', destinationType: 'sqlite', workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  const connection = await store.createConnection({ name: 'Connection', workspaceId,
    sourceId: source.sourceId, destinationId: destination.destinationId, schedule: { scheduleType: 'manual' } });
  const job = await store.createJob(connection.connectionId);
  const retries = [
    { completeFailures: 1, partialFailures: 0, successiveCompleteFailures: 1 },
    { completeFailures: 1, partialFailures: 1, successiveCompleteFailures: 0 },
    { completeFailures: 2, partialFailures: 1, successiveCompleteFailures: 1 },
  ];
  for (const [index, retry] of retries.entries()) {
    const claim = await store.claimNextJob();
    assert.equal(claim.job.jobId, job.jobId);
    await store.startJobAttempt(job.jobId, index + 1);
    await store.scheduleJobRetry(job.jobId, retry, new Date(0).toISOString(), 'Retry', index + 1,
      { attemptNumber: index + 1, progress: emptyProgress });
    await store.releaseJobClaim(job.jobId);
  }
  assert.equal((await store.claimNextJob()).job.jobId, job.jobId);
  await store.startJobAttempt(job.jobId, 4);
  const checkpoint = { type: 'STREAM', stream: {
    stream_descriptor: { name: 'items' }, stream_state: { offset: 4 },
  } };
  const staleAttempt = { jobId: job.jobId, attemptNumber: 4 };
  await store.saveConnectionState(connection.connectionId, [checkpoint], staleAttempt);
  // Releasing the claim simulates the worker losing its ownership connection.
  await store.releaseJobClaim(job.jobId);
  await store.recoverRunningJobs();
  await assert.rejects(async () => store.saveConnectionState(connection.connectionId, [], staleAttempt),
    /no longer running/u);
  await assert.rejects(async () => store.initializeConnectionState(connection.connectionId, [], staleAttempt),
    /no longer running/u);
  assert.deepEqual(await store.getConnectionState(connection.connectionId), [checkpoint]);
  const recovered = await store.claimNextJob();
  assert.equal(recovered.job.triggeredBy, 'recovery');
  assert.deepEqual(recovered.retryState, { completeFailures: 3, partialFailures: 1, successiveCompleteFailures: 2 });
  await store.startJobAttempt(recovered.job.jobId, 1);
  await store.releaseJobClaim(recovered.job.jobId);
  await store.recoverRunningJobs();
  const recoveredAgain = await store.claimNextJob();
  assert.equal(recoveredAgain.job.triggeredBy, 'recovery');
  assert.deepEqual(recoveredAgain.retryState, { completeFailures: 4, partialFailures: 1, successiveCompleteFailures: 3 });
  await store.startJobAttempt(recoveredAgain.job.jobId, 1);
  await store.finishJobAttempt(recoveredAgain.job.jobId, 1, 'failed', emptyProgress, workerStoppedMessage);
  await store.releaseJobClaim(recoveredAgain.job.jobId);
  await store.recoverRunningJobs();
  const orderly = await store.claimNextJob();
  assert.deepEqual(orderly.retryState, recoveredAgain.retryState);
  await store.startJobAttempt(orderly.job.jobId, 1);
  await store.finishJobAttempt(orderly.job.jobId, 1, 'failed', { ...emptyProgress, recordsCommitted: 2 },
    workerOwnershipLostMessage);
  await store.releaseJobClaim(orderly.job.jobId);
  await store.recoverRunningJobs();
  const ownershipLost = await store.claimNextJob();
  assert.deepEqual(ownershipLost.retryState, { completeFailures: 4, partialFailures: 2, successiveCompleteFailures: 0 });
  // An unexpected crash after claiming also consumes a failure.
  await store.releaseJobClaim(ownershipLost.job.jobId);
  await store.recoverRunningJobs();
  const pending = await store.claimNextJob();
  assert.deepEqual(pending.retryState, { completeFailures: 5, partialFailures: 2, successiveCompleteFailures: 1 });
  await store.returnUnstartedJob(pending);
  await store.releaseJobClaim(pending.job.jobId);
  await store.releaseWorkerOwnership('recovery-test');

  let executions = 0;
  const runner = new SyncJobRunner(store, { async runSync() { executions += 1; } }, 1, { maxCompleteFailures: 5 });
  try {
    await runner.start();
    const deadline = Date.now() + 5000;
    let final = await store.getJob(pending.job.jobId);
    while (final.status !== 'failed' && Date.now() < deadline) {
      await delay(20);
      final = await store.getJob(pending.job.jobId);
    }
    assert.equal(final.status, 'failed');
    assert.match(final.errorMessage, /retry limit/u);
    assert.equal(final.attempts.length, 0);
    assert.equal(executions, 0);
  } finally { await runner.close(); }
}

test('SQLite enforces retry limits across worker recovery', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try { await exercise(store); } finally { await store.releaseWorkerOwnership('recovery-test'); store.close(); }
});

test('PostgreSQL enforces retry limits across worker recovery', {
  skip: !process.env.AIRBYTE_TEST_POSTGRES_URL,
}, async () => {
  const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;
  const schema = 'airbyte_recovery_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString });
  const pool = new pg.Pool({ connectionString, options: '-c search_path=' + schema });
  let store;
  try {
    await admin.query('CREATE SCHEMA ' + schema);
    store = await PostgresControlPlaneStore.connect({ pool, secretsKey: 'a'.repeat(32) });
    await exercise(store);
  } finally {
    await store?.releaseWorkerOwnership('recovery-test');
    await store?.close();
    await pool.end();
    try { await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE'); } finally { await admin.end(); }
  }
});
