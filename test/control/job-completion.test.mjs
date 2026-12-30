import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';
import { PostgresControlPlaneStore } from '../../dist/control-plane/postgres-store.js';

const progress = { recordsRead: 4, recordsPassedToDestination: 4, recordsCommitted: 4,
  recordsRejected: 0, checkpointsCommitted: 1 };
const now = new Date().toISOString();
const result = { status: 'SUCCEEDED', startedAt: now, completedAt: now, ...progress };

async function exercise(store, checkCancellation) {
  assert.equal(await store.acquireWorkerOwnership('completion-test'), true);
  const workspaceId = (await store.getDefaultWorkspace()).workspaceId;
  const source = await store.createSource({ name: 'Source', sourceType: 'sqlite', workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  const destination = await store.createDestination({ name: 'Destination', destinationType: 'sqlite', workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  const connection = await store.createConnection({ name: 'Connection', workspaceId,
    sourceId: source.sourceId, destinationId: destination.destinationId, schedule: { scheduleType: 'manual' } });
  const job = await store.createJob(connection.connectionId);
  assert.equal((await store.claimNextJob()).job.jobId, job.jobId);
  await store.startJobAttempt(job.jobId, 1);
  await assert.rejects(async () => store.completeJob(job.jobId, result, { attemptNumber: 2, progress }),
    /attempt is no longer running/u);
  assert.equal((await store.getJob(job.jobId)).status, 'running');
  assert.equal((await store.listJobAttempts(job.jobId))[0].status, 'running');
  const invalidResult = { ...result };
  invalidResult.circular = invalidResult;
  await assert.rejects(async () => store.completeJob(job.jobId, invalidResult, { attemptNumber: 1, progress }));
  assert.equal((await store.getJob(job.jobId)).status, 'running');
  assert.equal((await store.listJobAttempts(job.jobId))[0].status, 'running');
  const scopedProgress = { ...progress, recordCountsScope: 'checkpointed' };
  await store.completeJob(job.jobId, { ...result, recordCountsScope: 'checkpointed' },
    { attemptNumber: 1, progress: scopedProgress });
  assert.equal((await store.getJob(job.jobId)).status, 'succeeded');
  const [attempt] = await store.listJobAttempts(job.jobId);
  assert.equal(attempt.status, 'succeeded');
  assert.equal(attempt.recordsCommitted, 4);
  assert.equal(attempt.recordCountsScope, 'checkpointed');
  assert.equal((await store.getJob(job.jobId)).result.recordCountsScope, 'checkpointed');
  assert.equal((await store.getOperationalMetrics()).checkpointedRecordCountAttempts, 1);
  await store.releaseJobClaim?.(job.jobId);

  const start = async () => {
    const job = await store.createJob(connection.connectionId);
    assert.equal((await store.claimNextJob()).job.jobId, job.jobId);
    await store.startJobAttempt(job.jobId, 1);
    return job;
  };
  const retryState = { completeFailures: 1, partialFailures: 0, successiveCompleteFailures: 1 };
  const nextAttemptAt = new Date(Date.now() + 60_000).toISOString();
  for (const transition of ['retry', 'fail', 'cancel']) {
    const current = await start();
    const change = (attemptNumber) => {
      const completion = { attemptNumber, progress: scopedProgress, failureType: 'transient_error' };
      if (transition === 'retry') return store.scheduleJobRetry(
        current.jobId, retryState, nextAttemptAt, 'Unavailable', 1, completion,
      );
      if (transition === 'fail') return store.failJob(current.jobId, 'Unavailable', completion);
      return store.cancelJob(current.jobId, completion);
    };
    await assert.rejects(async () => change(2), /attempt is no longer running/u);
    assert.equal((await store.getJob(current.jobId)).status, 'running');
    assert.equal((await store.listJobAttempts(current.jobId))[0].status, 'running');
    await change(1);
    const expected = transition === 'retry' ? 'incomplete' : transition === 'fail' ? 'failed' : 'cancelled';
    assert.equal((await store.getJob(current.jobId)).status, expected);
    const [attempt] = await store.listJobAttempts(current.jobId);
    assert.equal(attempt.status, transition === 'cancel' ? 'cancelled' : 'failed');
    assert.equal(attempt.recordsCommitted, 4);
    assert.equal(attempt.recordCountsScope, 'checkpointed');
    await store.releaseJobClaim?.(current.jobId);
    if (transition === 'retry') assert.equal(await store.cancelQueuedJob(current.jobId), true);
  }

  if (checkCancellation) {
    const cancelled = await store.createJob(connection.connectionId);
    assert.equal((await store.claimNextJob()).job.jobId, cancelled.jobId);
    await store.startJobAttempt(cancelled.jobId, 1);
    assert.equal(await store.requestJobCancellation(cancelled.jobId), true);
    const requested = await store.getJob(cancelled.jobId);
    assert.equal(requested.status, 'running');
    assert.ok(Number.isFinite(Date.parse(requested.cancelRequestedAt)));
    await store.completeJob(cancelled.jobId, result, { attemptNumber: 1, progress });
    const finished = await store.getJob(cancelled.jobId);
    assert.equal(finished.status, 'cancelled');
    assert.equal(finished.cancelRequestedAt, undefined);
    assert.equal((await store.listJobAttempts(cancelled.jobId))[0].status, 'cancelled');
    await store.releaseJobClaim?.(cancelled.jobId);
    for (const transition of ['retry', 'fail']) {
      const current = await start();
      await store.requestJobCancellation(current.jobId);
      const completion = { attemptNumber: 1, progress, failureType: 'transient_error' };
      if (transition === 'retry') {
        await store.scheduleJobRetry(current.jobId, retryState, nextAttemptAt, 'Unavailable', 1, completion);
      } else {
        await store.failJob(current.jobId, 'Unavailable', completion);
      }
      assert.equal((await store.getJob(current.jobId)).status, 'cancelled');
      assert.equal((await store.listJobAttempts(current.jobId))[0].status, 'cancelled');
      await store.releaseJobClaim?.(current.jobId);
    }
  }
}

test('SQLite completes the job and attempt together and honors cancellation', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try { await exercise(store, true); } finally { await store.releaseWorkerOwnership('completion-test'); store.close(); }
});

test('PostgreSQL completes the job and attempt together and honors cancellation', {
  skip: !process.env.AIRBYTE_TEST_POSTGRES_URL,
}, async () => {
  const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;
  const schema = 'airbyte_completion_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString });
  const pool = new pg.Pool({ connectionString, options: '-c search_path=' + schema });
  let store;
  try {
    await admin.query('CREATE SCHEMA ' + schema);
    store = await PostgresControlPlaneStore.connect({ pool, secretsKey: 'a'.repeat(32) });
    await exercise(store, true);
  } finally {
    await store?.releaseWorkerOwnership('completion-test');
    await store?.close();
    await pool.end();
    try { await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE'); } finally { await admin.end(); }
  }
});
