import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { PostgresControlPlaneStore } from '../../dist/control-plane/postgres-store.js';

const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;

test('PostgreSQL returns unstarted claims and honors cancellation', { skip: !connectionString }, async () => {
  const schema = 'airbyte_test_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString });
  const pool = new pg.Pool({ connectionString, options: '-c search_path=' + schema });
  let store;
  try {
    await admin.query('CREATE SCHEMA ' + schema);
    store = await PostgresControlPlaneStore.connect({ pool, secretsKey: 'a'.repeat(32) });
    assert.equal(await store.acquireWorkerOwnership('test-worker'), true);
    const workspaceId = (await store.getDefaultWorkspace()).workspaceId;
    const source = await store.createSource({ name: 'Source', sourceType: 'sqlite', workspaceId,
      configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
    const destination = await store.createDestination({ name: 'Destination', destinationType: 'sqlite', workspaceId,
      configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
    const connection = await store.createConnection({ name: 'Connection', workspaceId,
      sourceId: source.sourceId, destinationId: destination.destinationId, schedule: { scheduleType: 'manual' } });
    const job = await store.createJob(connection.connectionId);
    const first = await store.claimNextJob();
    assert.equal(first.job.jobId, job.jobId);
    await store.returnUnstartedJob(first);
    await store.releaseJobClaim(job.jobId);
    assert.equal((await store.getJob(job.jobId)).status, 'pending');
    assert.equal((await store.getJob(job.jobId)).startedAt, undefined);

    const second = await store.claimNextJob();
    await store.startJobAttempt(job.jobId, 1);
    await assert.rejects(store.returnUnstartedJob(second), /no longer available/);
    const progress = { recordsRead: 0, recordsPassedToDestination: 0, recordsCommitted: 0,
      recordsRejected: 0, checkpointsCommitted: 0 };
    await store.finishJobAttempt(job.jobId, 1, 'failed', progress, 'Retry');
    const retryAt = new Date(0).toISOString();
    await store.scheduleJobRetry(job.jobId, { completeFailures: 1, partialFailures: 0,
      successiveCompleteFailures: 1 }, retryAt, 'Retry', 1);
    await store.releaseJobClaim(job.jobId);
    const before = await store.getJob(job.jobId);
    const retry = await store.claimNextJob();
    await store.returnUnstartedJob(retry);
    await store.releaseJobClaim(job.jobId);
    const after = await store.getJob(job.jobId);
    assert.equal(after.status, 'incomplete');
    assert.equal(after.startedAt, before.startedAt);
    assert.equal(after.nextAttemptAt, retryAt);

    const last = await store.claimNextJob();
    assert.equal(await store.requestJobCancellation(job.jobId), true);
    await store.returnUnstartedJob(last);
    await store.releaseJobClaim(job.jobId);
    assert.equal((await store.getJob(job.jobId)).status, 'cancelled');
    assert.equal((await store.getJob(job.jobId)).attempts.length, 1);

    const cancelled = await store.createJob(connection.connectionId);
    const unstarted = await store.claimNextJob();
    assert.equal(unstarted.job.jobId, cancelled.jobId);
    await store.returnUnstartedJob(unstarted, true);
    await store.releaseJobClaim(cancelled.jobId);
    const cancelledJob = await store.getJob(cancelled.jobId);
    assert.equal(cancelledJob.status, 'cancelled');
    assert.ok(cancelledJob.endedAt);
    assert.equal(cancelledJob.nextAttemptAt, undefined);

    const retryable = await store.createJob(connection.connectionId);
    const retryClaim = await store.claimNextJob();
    assert.equal(retryClaim.job.jobId, retryable.jobId);
    const failure = { message: 'Startup failed', retryState: { completeFailures: 1,
      partialFailures: 0, successiveCompleteFailures: 1 }, nextAttemptAt: retryAt };
    await store.recordUnstartedJobFailure(retryable.jobId, failure);
    await store.releaseJobClaim(retryable.jobId);
    assert.equal((await store.getJob(retryable.jobId)).status, 'incomplete');
    assert.equal((await store.getJob(retryable.jobId)).attempts.length, 0);
    const resumed = await store.claimNextJob();
    assert.equal(resumed.retryState.completeFailures, 1);
    await store.startJobAttempt(retryable.jobId, 1);
    await assert.rejects(store.recordUnstartedJobFailure(retryable.jobId, failure), /already be running/u);
    await store.finishJobAttempt(retryable.jobId, 1, 'failed', progress, 'Connector failed');
    await store.scheduleJobRetry(retryable.jobId, failure.retryState, retryAt, 'Connector failed', 1);
    await store.releaseJobClaim(retryable.jobId);
    await store.claimNextJob();
    await store.requestJobCancellation(retryable.jobId);
    await store.recordUnstartedJobFailure(retryable.jobId, failure);
    await store.releaseJobClaim(retryable.jobId);
    const cancelledRetry = await store.getJob(retryable.jobId);
    assert.equal(cancelledRetry.status, 'cancelled');
    assert.equal(cancelledRetry.attempts[0].status, 'failed');

    const workspace = await store.getDefaultWorkspace();
    await store.updateWorkspace({ ...workspace, notifications: { failure: { webhook: {
      enabled: true, url: 'https://example.com/webhook',
    } } } });
    const terminal = await store.createJob(connection.connectionId);
    await store.claimNextJob();
    const terminalFailure = {
      message: 'Startup limit reached', retryState: failure.retryState,
    };
    await pool.query(`CREATE FUNCTION fail_webhook_insert() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION 'delivery unavailable'; END $$`);
    await pool.query('CREATE TRIGGER fail_webhook_insert BEFORE INSERT ON webhook_deliveries ' +
      'FOR EACH ROW EXECUTE FUNCTION fail_webhook_insert()');
    await assert.rejects(store.recordUnstartedJobFailure(terminal.jobId, terminalFailure), /delivery unavailable/u);
    assert.equal((await store.getJob(terminal.jobId)).status, 'running');
    const counts = await pool.query('SELECT complete_failures FROM jobs WHERE job_id = $1', [terminal.jobId]);
    assert.equal(counts.rows[0].complete_failures, 0);
    await pool.query('DROP TRIGGER fail_webhook_insert ON webhook_deliveries');
    await store.recordUnstartedJobFailure(terminal.jobId, terminalFailure);
    await store.releaseJobClaim(terminal.jobId);
    assert.equal((await store.getJob(terminal.jobId)).status, 'failed');
    assert.equal((await store.getJob(terminal.jobId)).errorMessage, 'Startup limit reached');
    const [delivery] = await store.claimWebhookDeliveries(new Date().toISOString(), 10);
    assert.equal(delivery.payload.notificationType, 'failure');
    assert.equal(delivery.payload.data.jobId, terminal.jobId);
    await store.completeWebhookDelivery(delivery.deliveryId);
  } finally {
    await store?.close();
    await pool.end();
    try {
      await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE');
    } finally {
      await admin.end();
    }
  }
});
